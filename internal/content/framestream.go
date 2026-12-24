package content

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/kochabx/strata/internal/strata"
)

// Read-ahead limits for seekable frames. The budget starts at one frame and
// doubles with every frame consumed, so short reads (a few lines) fetch little
// extra while long scans keep several range reads and decodes in flight.
const (
	PrefetchBytes  = 8 << 20
	prefetchFrames = 32
)

// frameDecoder decodes whole frames; DecodeAll is safe for concurrent use.
var frameDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)),
		zstd.WithDecoderMaxMemory(decoderMaxMemory),
		zstd.WithDecoderMaxWindow(decoderMaxWindow),
	)
})

// fitsInMemory reports whether every frame can be decoded into one buffer.
// Larger frames (written with a big frameSize) are streamed instead.
func fitsInMemory(frames []Frame) bool {
	for _, f := range frames {
		if f.DecompressedSize > decoderMaxMemory || f.CompressedSize > decoderMaxMemory {
			return false
		}
	}
	return true
}

const pooledFrameBytes = 2 << 20

var compressedFrames = sync.Pool{New: func() any { return new(make([]byte, pooledFrameBytes)) }}
var decodedFrames = sync.Pool{New: func() any { return new(make([]byte, pooledFrameBytes)) }}

type frameResult struct {
	buffer *[]byte
	frame  Frame
	data   []byte
	err    error
}

// frameStream reads consecutive seekable frames in order while fetching and
// decoding the next ones concurrently.
type frameStream struct {
	ctx    context.Context
	cancel context.CancelFunc
	order  chan chan frameResult

	mu        sync.Mutex
	wake      *sync.Cond
	ahead     int   // frames started but not yet taken by Read
	aheadSz   int64 // their compressed bytes
	budget    int64
	closed    bool
	cur       []byte
	current   *[]byte
	closeOnce sync.Once
	skip      int64
	err       error
}

func newFrameStream(parent context.Context, ra io.ReaderAt, frames []Frame, skip int64) *frameStream {
	return newScheduledFrameStream(parent, ra, frames, skip, nil)
}

func newScheduledFrameStream(parent context.Context, ra io.ReaderAt, frames []Frame, skip int64, submit func(func())) *frameStream {
	ctx, cancel := context.WithCancel(parent)
	s := &frameStream{
		ctx:    ctx,
		cancel: cancel,
		order:  make(chan chan frameResult, prefetchFrames+1),
		skip:   skip,
	}
	s.wake = sync.NewCond(&s.mu)
	go s.produce(ra, frames, submit)
	return s
}

// admit waits until frame may start: always when nothing is ahead, otherwise
// while the read-ahead budget allows it.
func (s *frameStream) admit(frame Frame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.closed && s.ahead > 0 && (s.ahead >= prefetchFrames || s.aheadSz+frame.CompressedSize > s.budget) {
		s.wake.Wait()
	}
	if s.closed {
		return false
	}
	s.ahead++
	s.aheadSz += frame.CompressedSize
	return true
}

func (s *frameStream) produce(ra io.ReaderAt, frames []Frame, submit func(func())) {
	defer close(s.order)
	for _, frame := range frames {
		if !s.admit(frame) {
			return
		}
		result := make(chan frameResult, 1)
		decode := func() {
			data, buffer, err := decodeFrame(s.ctx, ra, frame)
			result <- frameResult{frame: frame, data: data, buffer: buffer, err: err}
		}
		if submit == nil {
			go decode()
		} else {
			submit(decode)
		}
		s.order <- result // never blocks: at most prefetchFrames are ahead
	}
}

// taken records that Read took a frame and grows the budget.
func (s *frameStream) taken(frame Frame) {
	s.mu.Lock()
	s.ahead--
	s.aheadSz -= frame.CompressedSize
	s.budget = min(PrefetchBytes, max(2*s.budget, 2*frame.CompressedSize))
	s.mu.Unlock()
	s.wake.Signal()
}

func (s *frameStream) Read(p []byte) (int, error) {
	for len(s.cur) == 0 {
		s.releaseCurrent()
		if s.err != nil {
			return 0, s.err
		}
		result, ok := <-s.order
		if !ok {
			s.err = io.EOF
			continue
		}
		r := <-result
		s.taken(r.frame)
		if r.err != nil {
			s.err = r.err
			continue
		}
		if s.skip > 0 {
			drop := min(s.skip, int64(len(r.data)))
			r.data, s.skip = r.data[drop:], s.skip-drop
		}
		s.cur, s.current = r.data, r.buffer
	}
	n := copy(p, s.cur)
	s.cur = s.cur[n:]
	return n, nil
}

func (s *frameStream) releaseCurrent() {
	if s.current != nil {
		decodedFrames.Put(s.current)
		s.current = nil
	}
}

func (s *frameStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.releaseCurrent()
		s.cur = nil
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.wake.Broadcast()
		// Return prefetched buffers after their decoders finish.
		go func() {
			for pending := range s.order {
				if result := <-pending; result.buffer != nil {
					decodedFrames.Put(result.buffer)
				}
			}
		}()
	})
	return nil
}

func decodeFrame(ctx context.Context, ra io.ReaderAt, frame Frame) ([]byte, *[]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var compressed []byte
	if frame.CompressedSize <= pooledFrameBytes {
		buffer := compressedFrames.Get().(*[]byte)
		defer compressedFrames.Put(buffer)
		compressed = (*buffer)[:frame.CompressedSize]
	} else {
		compressed = make([]byte, frame.CompressedSize)
	}
	n, err := strata.ReadAtContext(ctx, ra, compressed, frame.Offset)
	if n == len(compressed) {
		err = nil
	} else if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	decoder, err := frameDecoder()
	if err != nil {
		return nil, nil, err
	}
	var buffer *[]byte
	var dst []byte
	if frame.DecompressedSize <= pooledFrameBytes {
		buffer = decodedFrames.Get().(*[]byte)
		dst = (*buffer)[:0]
	} else {
		dst = make([]byte, 0, frame.DecompressedSize)
	}
	data, err := decoder.DecodeAll(compressed, dst)
	if err != nil || int64(len(data)) != frame.DecompressedSize {
		if buffer != nil {
			decodedFrames.Put(buffer)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("decode frame at %d: %w", frame.Offset, err)
		}
		return nil, nil, fmt.Errorf("frame at %d decoded to %d bytes, seek table says %d", frame.Offset, len(data), frame.DecompressedSize)
	}
	return data, buffer, nil
}
