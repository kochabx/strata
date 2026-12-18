package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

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
	r := &RangeReader{ctx: t.Context(), client: fake, key: "k", size: 10}
	buf := make([]byte, 4)
	if n, err := r.ReadAt(buf, 3); n != 4 || err != nil || string(buf) != "3456" {
		t.Fatalf("n=%d err=%v buf=%q", n, err, buf)
	}
	if n, err := r.ReadAt(buf, 8); n != 2 || err != io.EOF || string(buf[:2]) != "89" {
		t.Fatalf("short read n=%d err=%v", n, err)
	}
	if fake.requests[1] != "bytes=8-9" {
		t.Fatalf("range clamped wrongly: %v", fake.requests)
	}
	if _, err := r.ReadAt(buf, 10); err != io.EOF {
		t.Fatalf("read past end err=%v", err)
	}
	cold := &RangeReader{ctx: t.Context(), client: &rangeFake{err: &smithy.GenericAPIError{Code: "InvalidObjectState"}}, size: 10}
	if _, err := cold.ReadAt(buf, 0); !errors.Is(err, strata.ErrObjectArchived) {
		t.Fatalf("cold err=%v", err)
	}
}
