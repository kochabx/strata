package fs

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

const compressionBufferSize = 1024 * 1024

var compressionWriters = sync.Pool{New: func() any {
	return bufio.NewWriterSize(io.Discard, compressionBufferSize)
}}

func releaseCompressionWriter(w *bufio.Writer) {
	w.Reset(io.Discard)
	compressionWriters.Put(w)
}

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
	buffered := compressionWriters.Get().(*bufio.Writer)
	buffered.Reset(pipeWriter)
	writer, err := content.NewSeekableWriter(buffered, level, frameSize)
	if err != nil {
		releaseCompressionWriter(buffered)
		cancel()
		_ = pipeReader.Close()
		_ = pipeWriter.Close()
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer releaseCompressionWriter(buffered)
		stopCancellation := context.AfterFunc(ctx, func() {
			_ = pipeWriter.CloseWithError(ctx.Err())
		})
		defer stopCancellation()
		buffer := bufferPool.Get().([]byte)
		defer bufferPool.Put(buffer)
		if _, err := io.CopyBuffer(writer, strata.ContextReader(ctx, source), buffer); err != nil {
			_ = pipeWriter.CloseWithError(fmt.Errorf("streaming compression failed: %w", err))
			_ = writer.Close()
			return
		}
		if err := writer.Close(); err != nil {
			_ = pipeWriter.CloseWithError(fmt.Errorf("finish seekable compression: %w", err))
			return
		}
		if err := buffered.Flush(); err != nil {
			_ = pipeWriter.CloseWithError(fmt.Errorf("flush seekable compression: %w", err))
			return
		}
		_ = pipeWriter.Close()
	}()
	return &zstdStream{PipeReader: pipeReader, cancel: cancel, done: done}, nil
}
