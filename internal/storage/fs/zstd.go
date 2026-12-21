package fs

import (
	"context"
	"fmt"
	"io"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

type zstdStream struct {
	*io.PipeReader
	cancel context.CancelFunc
	done   <-chan struct{}
}

func (s *zstdStream) Close() error {
	s.cancel()
	err := s.PipeReader.Close()
	<-s.done
	return err
}

// NewSeekableStream compresses source into seekable zstd frames of frameSize
// raw bytes with a trailing seek table and line index. Closing it cancels and
// waits for the producer.
func NewSeekableStream(ctx context.Context, source io.Reader, level, frameSize int) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	pipeReader, pipeWriter := io.Pipe()
	writer, err := content.NewSeekableWriter(pipeWriter, level, frameSize)
	if err != nil {
		cancel()
		_ = pipeReader.Close()
		_ = pipeWriter.Close()
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		stopCancellation := context.AfterFunc(ctx, func() {
			_ = pipeWriter.CloseWithError(ctx.Err())
		})
		defer stopCancellation()
		bufPtr := bufferPool.Get().(*[]byte)
		defer bufferPool.Put(bufPtr)
		if _, err := io.CopyBuffer(writer, strata.ContextReader(ctx, source), *bufPtr); err != nil {
			_ = pipeWriter.CloseWithError(fmt.Errorf("streaming compression failed: %w", err))
			writer.Abort()
			return
		}
		if err := writer.Close(); err != nil {
			_ = pipeWriter.CloseWithError(fmt.Errorf("finish seekable compression: %w", err))
			return
		}
		_ = pipeWriter.Close()
	}()
	return &zstdStream{PipeReader: pipeReader, cancel: cancel, done: done}, nil
}
