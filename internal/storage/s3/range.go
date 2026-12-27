package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

const tailCacheBytes = 256 << 10

type rangeClient interface {
	GetObject(context.Context, *awss3.GetObjectInput, ...func(*awss3.Options)) (*awss3.GetObjectOutput, error)
}

// RangeReader implements io.ReaderAt over one object with HTTP Range requests.
// A 64 KiB tail suffix cache collapses seekable footer + table + index reads
// into a single HTTP round-trip for typical archives.
type RangeReader struct {
	ctx    context.Context
	client rangeClient
	bucket string
	key    string
	size   int64

	reads      *atomic.Int64
	tailMu     sync.Mutex
	tailLoaded bool
	tailOff    int64
	tail       []byte
}

// RangeReader opens key for random access. size is the stored object size.
func (s *Store) RangeReader(ctx context.Context, key string, size int64) *RangeReader {
	return &RangeReader{ctx: ctx, client: s.client, bucket: s.bucket, key: key, size: size, reads: &s.rangeReads}
}

func (s *Store) RangeReads() int64 {
	if s == nil {
		return 0
	}
	return s.rangeReads.Load()
}

func (r *RangeReader) Size() int64 { return r.size }

func (r *RangeReader) ReadAt(p []byte, off int64) (int, error) {
	return r.readAt(r.ctx, p, off)
}

func (r *RangeReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	return strata.ReadAtWithOwner(ctx, r.ctx, p, off, r.readAt)
}

func (r *RangeReader) readAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	wantEnd := min(off+int64(len(p)), r.size)
	if tailStart := max(int64(0), r.size-tailCacheBytes); off >= tailStart {
		data, base, err := r.loadTail(ctx, tailStart)
		if err != nil {
			return 0, err
		}
		if off >= base && wantEnd-base <= int64(len(data)) {
			n := copy(p, data[off-base:wantEnd-base])
			if off+int64(n) >= r.size && n < len(p) {
				return n, io.EOF
			}
			return n, nil
		}
	}
	return r.fetchRange(ctx, p, off, wantEnd)
}

func (r *RangeReader) loadTail(ctx context.Context, tailStart int64) ([]byte, int64, error) {
	r.tailMu.Lock()
	defer r.tailMu.Unlock()
	if r.tailLoaded {
		return r.tail, r.tailOff, nil
	}
	buf := make([]byte, r.size-tailStart)
	n, err := r.fetchRange(ctx, buf, tailStart, r.size)
	if err != nil {
		return nil, 0, err
	}
	if int64(n) < r.size-tailStart {
		return nil, 0, io.ErrUnexpectedEOF
	}
	r.tailLoaded = true
	r.tailOff = tailStart
	r.tail = buf[:n]
	return r.tail, r.tailOff, nil
}

func (r *RangeReader) fetchRange(ctx context.Context, p []byte, off, wantEnd int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.reads != nil {
		r.reads.Add(1)
	}
	end := wantEnd - 1
	out, err := r.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(r.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", off, end)),
	})
	if err != nil {
		return 0, mapObjectError(r.key, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(out.Body, 4<<10))
		_ = out.Body.Close()
	}()
	// Reject an unrequested full-object 200 response when reading past offset 0.
	if off > 0 && aws.ToString(out.ContentRange) == "" && aws.ToInt64(out.ContentLength) == r.size {
		return 0, fmt.Errorf("read object %q range: server ignored Range header", r.key)
	}
	n, err := io.ReadFull(out.Body, p[:wantEnd-off])
	if err != nil {
		return n, fmt.Errorf("read object %q range: %w", r.key, err)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// mapObjectError normalizes cold-storage and missing-object S3 errors.
func mapObjectError(key string, err error) error {
	if isNotFoundError(err) {
		return fmt.Errorf("%w: object %q", strata.ErrNotFound, key)
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok && api.ErrorCode() == "InvalidObjectState" {
		return fmt.Errorf("%w: object %q: %w", strata.ErrObjectArchived, key, err)
	}
	return fmt.Errorf("get object %q: %w", key, err)
}
