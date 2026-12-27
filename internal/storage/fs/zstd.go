package fs

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

type zstdStream struct {
	*io.PipeReader
	writer *content.SeekableWriter
	cancel context.CancelFunc
	done   <-chan struct{}
}

// FileBloom returns the OR-merged file-level 4-gram Bloom filter after the
// stream finishes compressing.
func (s *zstdStream) FileBloom() []byte {
	<-s.done
	return s.writer.FileBloom()
}

func (s *zstdStream) Close() error {
	s.cancel()
	err := s.PipeReader.Close()
	<-s.done
	return err
}

const (
	asyncPipeSlots     = 4
	asyncPipeChunkSize = 256 << 10
)

var asyncPipeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, asyncPipeChunkSize)
		return &b
	},
}

// bufferedPipeWriter decouples the seekable zstd compressor goroutine from
// the synchronous io.Pipe reader so frame compression and S3 uploads overlap.
type bufferedPipeWriter struct {
	pw     *io.PipeWriter
	chunks chan []byte
	done   chan struct{}
	errMu  sync.Mutex
	err    error
	closed bool
}

func newBufferedPipeWriter(pw *io.PipeWriter) *bufferedPipeWriter {
	bw := &bufferedPipeWriter{
		pw:     pw,
		chunks: make(chan []byte, asyncPipeSlots),
		done:   make(chan struct{}),
	}
	go bw.drain()
	return bw
}

func (b *bufferedPipeWriter) drain() {
	defer close(b.done)
	for chunk := range b.chunks {
		if b.getErr() == nil {
			if _, err := b.pw.Write(chunk); err != nil {
				b.setErr(err)
			}
		}
		if cap(chunk) == asyncPipeChunkSize {
			buf := chunk[:asyncPipeChunkSize]
			asyncPipeBufPool.Put(&buf)
		}
	}
}

func (b *bufferedPipeWriter) setErr(err error) {
	b.errMu.Lock()
	if b.err == nil {
		b.err = err
	}
	b.errMu.Unlock()
}

func (b *bufferedPipeWriter) getErr() error {
	b.errMu.Lock()
	err := b.err
	b.errMu.Unlock()
	return err
}

func (b *bufferedPipeWriter) Write(p []byte) (int, error) {
	if err := b.getErr(); err != nil {
		return 0, err
	}
	total := len(p)
	for len(p) > 0 {
		if err := b.getErr(); err != nil {
			return total - len(p), err
		}
		n := min(len(p), asyncPipeChunkSize)
		bp := asyncPipeBufPool.Get().(*[]byte)
		chunk := (*bp)[:n]
		copy(chunk, p[:n])
		b.chunks <- chunk
		p = p[n:]
	}
	return total, nil
}

func (b *bufferedPipeWriter) CloseWithError(err error) error {
	if !b.closed {
		b.closed = true
		close(b.chunks)
	}
	<-b.done
	if err == nil {
		err = b.getErr()
	}
	return b.pw.CloseWithError(err)
}

// NewSeekableStream compresses source into seekable zstd frames of frameSize
// raw bytes with a trailing seek table and line index. Closing it cancels and
// waits for the producer.
func NewSeekableStream(ctx context.Context, source io.Reader, level, frameSize int) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	pipeReader, pipeWriter := io.Pipe()
	bw := newBufferedPipeWriter(pipeWriter)
	writer, err := content.NewSeekableWriter(bw, level, frameSize)
	if err != nil {
		cancel()
		_ = pipeReader.Close()
		_ = bw.CloseWithError(err)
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
			writer.Abort()
			_ = bw.CloseWithError(fmt.Errorf("streaming compression failed: %w", err))
			return
		}
		if err := writer.Close(); err != nil {
			_ = bw.CloseWithError(fmt.Errorf("finish seekable compression: %w", err))
			return
		}
		_ = bw.CloseWithError(nil)
	}()
	return &zstdStream{PipeReader: pipeReader, writer: writer, cancel: cancel, done: done}, nil
}
