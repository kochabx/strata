// Package content is the I/O engine shared by hot (local) and cold (S3) reads:
// seekable zstd framing, binary sniffing, line reads, tail and resumable scans.
package content

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Seekable zstd format (https://github.com/facebook/zstd/blob/dev/contrib/seekable_format):
// independent zstd frames, then skippable frames that standard `zstd -d` ignores.
const (
	seekTableMagic    = 0x184D2A5E // skippable frame holding the seek table (last frame)
	lineIndexMagic    = 0x184D2A5F // skippable frame holding per-frame newline counts
	seekableFooter    = 0x8F92EAB1
	footerSize        = 9 // number_of_frames u32 + descriptor u8 + magic u32
	skippableHeader   = 8 // magic u32 + size u32
	DefaultFrameSize  = 2 << 20
	maxSeekTableBytes = 64 << 20
)

// Frame describes one independently decodable zstd frame.
type Frame struct {
	Offset           int64 // compressed offset of the frame
	CompressedSize   int64
	DecompressedSize int64
	Start            int64 // decompressed offset of the first byte
	Lines            int64 // newline count within the frame
	LinesBefore      int64 // newlines in all previous frames
}

// SeekableWriter compresses into independent frames of FrameSize raw bytes and
// appends a line index and a standard seek table when closed.
type SeekableWriter struct {
	w           io.Writer
	encoder     *zstd.Encoder
	encoderPool *sync.Pool
	frameSize   int
	buf         []byte
	compBuf     []byte
	frames      []Frame
	written     int64
	closed      bool
}

var seekableEncoders [zstd.SpeedUltraCompression + 1]sync.Pool

// NewSeekableWriter writes frames to w. level is the zstd level (1–22).
func NewSeekableWriter(w io.Writer, level, frameSize int) (*SeekableWriter, error) {
	if frameSize <= 0 {
		frameSize = DefaultFrameSize
	}
	if frameSize > 1<<30 {
		return nil, fmt.Errorf("frame size %d exceeds 1 GiB", frameSize)
	}
	encoderLevel := zstd.EncoderLevelFromZstd(level)
	pool := &seekableEncoders[encoderLevel]
	encoder, _ := pool.Get().(*zstd.Encoder)
	if encoder == nil {
		var err error
		encoder, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(encoderLevel),
			zstd.WithEncoderConcurrency(1),
			zstd.WithZeroFrames(true),
		)
		if err != nil {
			return nil, err
		}
	}
	return &SeekableWriter{w: w, encoder: encoder, encoderPool: pool, frameSize: frameSize}, nil
}

func (s *SeekableWriter) Write(p []byte) (int, error) {
	if s.closed {
		return 0, errors.New("write to closed seekable writer")
	}
	total := len(p)
	for len(p) > 0 {
		n := min(len(p), s.frameSize-len(s.buf))
		// Small archives need only the bytes they actually contain.
		if len(s.buf)+n > cap(s.buf) && len(s.buf)+n >= 64<<10 {
			buf := make([]byte, len(s.buf), s.frameSize)
			copy(buf, s.buf)
			s.buf = buf
		}
		s.buf = append(s.buf, p[:n]...)
		p = p[n:]
		if len(s.buf) == s.frameSize {
			if err := s.flushFrame(); err != nil {
				return total - len(p), err
			}
		}
	}
	return total, nil
}

func (s *SeekableWriter) flushFrame() error {
	if len(s.buf) == 0 {
		return nil
	}
	s.compBuf = s.encoder.EncodeAll(s.buf, s.compBuf[:0])
	if _, err := s.w.Write(s.compBuf); err != nil {
		return err
	}
	frame := Frame{
		Offset:           s.written,
		CompressedSize:   int64(len(s.compBuf)),
		DecompressedSize: int64(len(s.buf)),
		Lines:            int64(bytes.Count(s.buf, []byte{'\n'})),
	}
	if n := len(s.frames); n > 0 {
		prev := s.frames[n-1]
		frame.Start = prev.Start + prev.DecompressedSize
		frame.LinesBefore = prev.LinesBefore + prev.Lines
	}
	s.frames = append(s.frames, frame)
	s.written += frame.CompressedSize
	s.buf = s.buf[:0]
	return nil
}

// Abort releases the pooled encoder without compressing partial data or writing trailers.
func (s *SeekableWriter) Abort() {
	if s.closed {
		return
	}
	s.closed = true
	if s.encoder != nil {
		s.encoderPool.Put(s.encoder)
		s.encoder = nil
	}
	s.buf = nil
	s.compBuf = nil
}

// Close flushes the last frame and writes the line index and seek table.
// It does not close the underlying writer.
func (s *SeekableWriter) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	defer func() {
		if s.encoder != nil {
			s.encoderPool.Put(s.encoder)
			s.encoder = nil
		}
		s.buf = nil
		s.compBuf = nil
	}()
	if err := s.flushFrame(); err != nil {
		return err
	}
	if len(s.frames) == 0 {
		// An empty input still yields a valid (empty) zstd frame.
		s.compBuf = s.encoder.EncodeAll(nil, s.compBuf[:0])
		if _, err := s.w.Write(s.compBuf); err != nil {
			return err
		}
		s.frames = append(s.frames, Frame{CompressedSize: int64(len(s.compBuf))})
		s.written += int64(len(s.compBuf))
	}
	var scratch [4]byte
	var index bytes.Buffer
	index.Grow((len(s.frames) + 1) * 4)
	for _, frame := range s.frames {
		binary.LittleEndian.PutUint32(scratch[:], uint32(frame.Lines))
		index.Write(scratch[:])
	}
	binary.LittleEndian.PutUint32(scratch[:], uint32(len(s.frames)))
	index.Write(scratch[:])
	if err := s.writeSkippable(lineIndexMagic, index.Bytes()); err != nil {
		return err
	}

	var table bytes.Buffer
	table.Grow(len(s.frames)*8 + footerSize)
	for _, frame := range s.frames {
		binary.LittleEndian.PutUint32(scratch[:], uint32(frame.CompressedSize))
		table.Write(scratch[:])
		binary.LittleEndian.PutUint32(scratch[:], uint32(frame.DecompressedSize))
		table.Write(scratch[:])
	}
	binary.LittleEndian.PutUint32(scratch[:], uint32(len(s.frames)))
	table.Write(scratch[:])
	table.WriteByte(0) // descriptor: no checksums
	binary.LittleEndian.PutUint32(scratch[:], seekableFooter)
	table.Write(scratch[:])
	return s.writeSkippable(seekTableMagic, table.Bytes())
}

func (s *SeekableWriter) writeSkippable(magic uint32, payload []byte) error {
	var header [skippableHeader]byte
	binary.LittleEndian.PutUint32(header[0:4], magic)
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(payload)))
	if _, err := s.w.Write(header[:]); err != nil {
		return err
	}
	if _, err := s.w.Write(payload); err != nil {
		return err
	}
	s.written += int64(len(header) + len(payload))
	return nil
}

// Frames returns the frames written so far.
func (s *SeekableWriter) Frames() []Frame { return s.frames }

// CompressedSize is the number of bytes written, including index frames.
func (s *SeekableWriter) CompressedSize() int64 { return s.written }

// readSeekTable parses the trailing seek table and optional line index. It
// returns nil frames (and no error) when ra has no seek table.
func readSeekTable(ra io.ReaderAt, size int64) ([]Frame, error) {
	if size < footerSize+skippableHeader {
		return nil, nil
	}
	var footer [footerSize]byte
	if _, err := ra.ReadAt(footer[:], size-footerSize); err != nil {
		return nil, fmt.Errorf("read seek table footer: %w", err)
	}
	if binary.LittleEndian.Uint32(footer[5:]) != seekableFooter {
		return nil, nil
	}
	count := int64(binary.LittleEndian.Uint32(footer[:]))
	checksums := footer[4]&0x80 != 0
	entry := int64(8)
	if checksums {
		entry = 12
	}
	tableSize := count*entry + footerSize
	const maxSeekFrames = 1 << 20
	if count == 0 || count > maxSeekFrames || tableSize > maxSeekTableBytes || tableSize+skippableHeader > size {
		return nil, nil
	}
	table := make([]byte, tableSize+skippableHeader)
	tableStart := size - int64(len(table))
	if _, err := ra.ReadAt(table, tableStart); err != nil {
		return nil, fmt.Errorf("read seek table: %w", err)
	}
	if binary.LittleEndian.Uint32(table) != seekTableMagic || int64(binary.LittleEndian.Uint32(table[4:])) != tableSize {
		return nil, nil
	}
	frames := make([]Frame, count)
	var offset, start int64
	for i := range frames {
		p := table[skippableHeader+int64(i)*entry:]
		frames[i] = Frame{
			Offset:           offset,
			CompressedSize:   int64(binary.LittleEndian.Uint32(p)),
			DecompressedSize: int64(binary.LittleEndian.Uint32(p[4:])),
			Start:            start,
			Lines:            -1,
		}
		offset += frames[i].CompressedSize
		start += frames[i].DecompressedSize
	}
	readLineIndex(ra, tableStart, frames)
	return frames, nil
}

// readLineIndex fills Lines when the Strata line index precedes the seek table.
func readLineIndex(ra io.ReaderAt, end int64, frames []Frame) {
	payload := int64(len(frames))*4 + 4
	start := end - payload - skippableHeader
	if start < 0 {
		return
	}
	buf := make([]byte, payload+skippableHeader)
	if _, err := ra.ReadAt(buf, start); err != nil {
		return
	}
	if binary.LittleEndian.Uint32(buf) != lineIndexMagic || int64(binary.LittleEndian.Uint32(buf[4:])) != payload ||
		int(binary.LittleEndian.Uint32(buf[len(buf)-4:])) != len(frames) {
		return
	}
	var before int64
	for i := range frames {
		frames[i].Lines = int64(binary.LittleEndian.Uint32(buf[skippableHeader+i*4:]))
		frames[i].LinesBefore = before
		before += frames[i].Lines
	}
}
