package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

type rangeFake struct {
	data     []byte
	requests []string
	err      error
}

func (f *rangeFake) GetObject(
	_ context.Context,
	in *awss3.GetObjectInput,
	_ ...func(*awss3.Options),
) (*awss3.GetObjectOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.requests = append(f.requests, *in.Range)
	var start, end int64
	fmt.Sscanf(*in.Range, "bytes=%d-%d", &start, &end)
	return &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(f.data[start : end+1]))}, nil
}

func TestRangeReaderReadAt(t *testing.T) {
	fake := &rangeFake{data: []byte("0123456789")}
	var reads atomic.Int64
	r := &RangeReader{ctx: t.Context(), client: fake, key: "k", size: 10, reads: &reads}
	buf := make([]byte, 4)
	if n, err := r.ReadAt(buf, 3); n != 4 || err != nil || string(buf) != "3456" {
		t.Fatalf("n=%d err=%v buf=%q", n, err, buf)
	}
	if n, err := r.ReadAt(buf, 8); n != 2 || err != io.EOF || string(buf[:2]) != "89" {
		t.Fatalf("short read n=%d err=%v", n, err)
	}
	if reads.Load() != 1 || len(fake.requests) != 1 || fake.requests[0] != "bytes=0-9" {
		t.Fatalf("expected single tail-cached request, got: %v", fake.requests)
	}
	if _, err := r.ReadAt(buf, 10); err != io.EOF {
		t.Fatalf("read past end err=%v", err)
	}

	largeData := make([]byte, tailCacheBytes+100)
	for i := range largeData {
		largeData[i] = byte('a' + i%26)
	}
	largeFake := &rangeFake{data: largeData}
	lr := &RangeReader{ctx: t.Context(), client: largeFake, key: "large", size: int64(len(largeData))}
	if n, err := lr.ReadAt(buf, 3); n != 4 || err != nil {
		t.Fatalf("large head read n=%d err=%v", n, err)
	}
	if len(largeFake.requests) != 1 || largeFake.requests[0] != "bytes=3-6" {
		t.Fatalf("expected clamped head range, got: %v", largeFake.requests)
	}

	cold := &RangeReader{ctx: t.Context(), client: &rangeFake{err: &smithy.GenericAPIError{Code: "InvalidObjectState"}}, size: 10}
	if _, err := cold.ReadAt(buf, 0); !errors.Is(err, strata.ErrObjectArchived) {
		t.Fatalf("cold err=%v", err)
	}
}

type blockingRangeClient struct{}

func (blockingRangeClient) GetObject(ctx context.Context, _ *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRangeReaderCancelsInflightRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &RangeReader{ctx: t.Context(), client: blockingRangeClient{}, key: "k", size: 2 * tailCacheBytes}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := r.ReadAtContext(ctx, make([]byte, 1), 0)
			done <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("read error: %v", err)
		}
	})
}

type countingErrorRangeClient struct {
	calls atomic.Int64
	err   error
	body  []byte
}

func (c *countingErrorRangeClient) GetObject(_ context.Context, _ *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	c.calls.Add(1)
	if c.err != nil {
		return nil, c.err
	}
	return &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(c.body))}, nil
}

func TestRangeReaderLoadTailEOFAndSingleErrorRequest(t *testing.T) {
	eofClient := &countingErrorRangeClient{body: nil}
	r := &RangeReader{ctx: t.Context(), client: eofClient, key: "k", size: 10}
	buf := make([]byte, 4)
	if _, err := r.ReadAt(buf, 0); err == nil {
		t.Fatal("expected error on 0-byte EOF tail response")
	}
	if _, err := r.ReadAt(buf, 2); err == nil {
		t.Fatal("expected error on second read after 0-byte EOF tail response")
	}

	errClient := &countingErrorRangeClient{err: &smithy.GenericAPIError{Code: "InvalidObjectState"}}
	rErr := &RangeReader{ctx: t.Context(), client: errClient, key: "k", size: 10}
	if _, err := rErr.ReadAt(buf, 0); !errors.Is(err, strata.ErrObjectArchived) {
		t.Fatalf("err=%v", err)
	}
	if got := errClient.calls.Load(); got != 1 {
		t.Fatalf("GetObject calls=%d, want 1", got)
	}
}
