package s3

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

type rangeClient interface {
	GetObject(context.Context, *awss3.GetObjectInput, ...func(*awss3.Options)) (*awss3.GetObjectOutput, error)
}

// RangeReader implements io.ReaderAt over one object with HTTP Range requests.
// Each ReadAt is one request; callers batch reads (frames, seek tables).
type RangeReader struct {
	ctx    context.Context
	client rangeClient
	bucket string
	key    string
	size   int64
}

// RangeReader opens key for random access. size is the stored object size.
func (s *Store) RangeReader(ctx context.Context, key string, size int64) *RangeReader {
	return &RangeReader{ctx: ctx, client: s.client, bucket: s.bucket, key: key, size: size}
}

func (r *RangeReader) Size() int64 { return r.size }

func (r *RangeReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	end := min(off+int64(len(p)), r.size) - 1
	out, err := r.client.GetObject(r.ctx, &awss3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(r.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", off, end)),
	})
	if err != nil {
		return 0, mapGetError(r.key, err)
	}
	defer out.Body.Close()
	n, err := io.ReadFull(out.Body, p[:end-off+1])
	if err != nil {
		return n, fmt.Errorf("read object %q range: %w", r.key, err)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// mapGetError keeps the cold-storage error recognizable to callers.
func mapGetError(key string, err error) error {
	if api, ok := errors.AsType[smithy.APIError](err); ok && api.ErrorCode() == "InvalidObjectState" {
		return fmt.Errorf("%w: object %q: %w", strata.ErrObjectArchived, key, err)
	}
	return fmt.Errorf("get object %q: %w", key, err)
}
