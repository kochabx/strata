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
	bloomIndexMagic   = 0x184D2A5D // skippable frame holding per-frame 4-gram Bloom filters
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
// appends a bloom index, line index, and standard seek table when closed.
type SeekableWriter struct {
	w           io.Writer
	encoder     *zstd.Encoder
	encoderPool *sync.Pool
	frameSize   int
	buf         []byte
	compBuf     []byte
	frames      []Frame
	blooms      []Bloom
	fileBloom   Bloom
	hasBloom    bool
	written     int64
	closed      bool
}

// FileBloom returns the OR-merged 4-gram Bloom filter for all frames written so far.
// Call after Close() to obtain the final file-level filter.
func (s *SeekableWriter) FileBloom() []byte {
	if !s.hasBloom {
		return nil
	}
	out := make([]byte, BloomBytes)
	copy(out, s.fileBloom[:])
	return out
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
			if err := s.flushAlignedFrame(); err != nil {
				return total - len(p), err
			}
		}
	}
	return total, nil
}

// flushAlignedFrame flushes up to the last newline in the second half of buf
// when available so log lines do not straddle frame boundaries (making
// per-frame Bloom pruning 100% exact for normal lines).
func (s *SeekableWriter) flushAlignedFrame() error {
	if len(s.buf) == 0 {
		return nil
	}
	split := len(s.buf)
	if nl := bytes.LastIndexByte(s.buf, '\n'); nl >= len(s.buf)/2 {
		split = nl + 1
	}
	if err := s.flushSlice(s.buf[:split]); err != nil {
		return err
	}
	if split < len(s.buf) {
		n := copy(s.buf, s.buf[split:])
		s.buf = s.buf[:n]
	} else {
		s.buf = s.buf[:0]
	}
	return nil
}

func (s *SeekableWriter) flushFrame() error {
	if len(s.buf) == 0 {
		return nil
	}
	err := s.flushSlice(s.buf)
	s.buf = s.buf[:0]
	return err
}

func (s *SeekableWriter) flushSlice(data []byte) error {
	var fb Bloom
	var lines int64
	if len(data) >= 64<<10 {
		// Overlap Bloom indexing and newline counting with zstd compression.
		var wg sync.WaitGroup
		wg.Go(func() {
			lines = int64(bytes.Count(data, []byte{'\n'}))
			fb.AddBytes(data)
		})
		s.compBuf = s.encoder.EncodeAll(data, s.compBuf[:0])
		wg.Wait()
	} else {
		s.compBuf = s.encoder.EncodeAll(data, s.compBuf[:0])
		lines = int64(bytes.Count(data, []byte{'\n'}))
		fb.AddBytes(data)
	}
	if _, err := s.w.Write(s.compBuf); err != nil {
		return err
	}
	frame := Frame{
		Offset:           s.written,
		CompressedSize:   int64(len(s.compBuf)),
		DecompressedSize: int64(len(data)),
		Lines:            lines,
	}
	if n := len(s.frames); n > 0 {
		prev := s.frames[n-1]
		frame.Start = prev.Start + prev.DecompressedSize
		frame.LinesBefore = prev.LinesBefore + prev.Lines
	}
	s.blooms = append(s.blooms, fb)
	s.fileBloom.Merge(&fb)
	s.hasBloom = true
	s.frames = append(s.frames, frame)
	s.written += frame.CompressedSize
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
	if len(s.blooms) == len(s.frames) && len(s.blooms) > 0 {
		var bloomBuf bytes.Buffer
		bloomBuf.Grow(len(s.blooms)*BloomBytes + 4)
		for i := range s.blooms {
			bloomBuf.Write(s.blooms[i][:])
		}
		binary.LittleEndian.PutUint32(scratch[:], uint32(len(s.blooms)))
		bloomBuf.Write(scratch[:])
		if err := s.writeSkippable(bloomIndexMagic, bloomBuf.Bytes()); err != nil {
			return err
		}
	}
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

// readSeekTable parses the seek table, mandatory line index, and optional
// per-frame bloom index written by Strata.
func readSeekTable(ra io.ReaderAt, size int64) ([]Frame, []Bloom, error) {
	return readSeekTableWithOptions(ra, size, true)
}

func readSeekTableWithOptions(ra io.ReaderAt, size int64, loadBlooms bool) ([]Frame, []Bloom, error) {
	if size < footerSize+skippableHeader {
		return nil, nil, errors.New("invalid Strata archive seek table")
	}
	var footer [footerSize]byte
	if _, err := ra.ReadAt(footer[:], size-footerSize); err != nil {
		return nil, nil, fmt.Errorf("read seek table footer: %w", err)
	}
	if binary.LittleEndian.Uint32(footer[5:]) != seekableFooter {
		return nil, nil, errors.New("invalid Strata archive seek table")
	}
	count := int64(binary.LittleEndian.Uint32(footer[:]))
	if footer[4] != 0 {
		return nil, nil, errors.New("unsupported Strata archive seek table descriptor")
	}
	const entry = int64(8)
	tableSize := count*entry + footerSize
	const maxSeekFrames = 1 << 20
	if count == 0 || count > maxSeekFrames || tableSize > maxSeekTableBytes || tableSize+skippableHeader > size {
		return nil, nil, errors.New("invalid Strata archive seek table")
	}
	table := make([]byte, tableSize+skippableHeader)
	tableStart := size - int64(len(table))
	if _, err := ra.ReadAt(table, tableStart); err != nil {
		return nil, nil, fmt.Errorf("read seek table: %w", err)
	}
	if binary.LittleEndian.Uint32(table) != seekTableMagic || int64(binary.LittleEndian.Uint32(table[4:])) != tableSize {
		return nil, nil, errors.New("invalid Strata archive seek table")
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
		}
		offset += frames[i].CompressedSize
		start += frames[i].DecompressedSize
	}
	blooms, err := readLineAndBloomIndex(ra, tableStart, offset, frames, loadBlooms)
	if err != nil {
		return nil, nil, err
	}
	return frames, blooms, nil
}

// readLineAndBloomIndex fills the line counts, checks frame sizes, and reads
// the optional per-frame bloom index when loadBlooms is true.
func readLineAndBloomIndex(ra io.ReaderAt, end, frameBytes int64, frames []Frame, loadBlooms bool) ([]Bloom, error) {
	payload := int64(len(frames))*4 + 4
	start := end - payload - skippableHeader
	if start < 0 {
		return nil, errors.New("invalid Strata archive line index offset")
	}
	bloomPayload := int64(len(frames))*BloomBytes + 4
	bloomFrameSize := bloomPayload + skippableHeader
	hasBloom := start == frameBytes+bloomFrameSize
	if start != frameBytes && !hasBloom {
		return nil, errors.New("invalid Strata archive line index offset")
	}
	buf := make([]byte, payload+skippableHeader)
	if _, err := ra.ReadAt(buf, start); err != nil {
		return nil, fmt.Errorf("read Strata archive line index: %w", err)
	}
	if binary.LittleEndian.Uint32(buf) != lineIndexMagic || int64(binary.LittleEndian.Uint32(buf[4:])) != payload ||
		int(binary.LittleEndian.Uint32(buf[len(buf)-4:])) != len(frames) {
		return nil, errors.New("invalid Strata archive line index")
	}
	var before int64
	for i := range frames {
		frames[i].Lines = int64(binary.LittleEndian.Uint32(buf[skippableHeader+i*4:]))
		frames[i].LinesBefore = before
		before += frames[i].Lines
	}
	if !hasBloom || !loadBlooms {
		return nil, nil
	}
	bloomBuf := make([]byte, bloomFrameSize)
	if _, err := ra.ReadAt(bloomBuf, frameBytes); err != nil {
		return nil, fmt.Errorf("read Strata archive bloom index: %w", err)
	}
	if binary.LittleEndian.Uint32(bloomBuf) != bloomIndexMagic || int64(binary.LittleEndian.Uint32(bloomBuf[4:])) != bloomPayload ||
		int(binary.LittleEndian.Uint32(bloomBuf[len(bloomBuf)-4:])) != len(frames) {
		return nil, errors.New("invalid Strata archive bloom index")
	}
	blooms := make([]Bloom, len(frames))
	for i := range blooms {
		off := skippableHeader + i*BloomBytes
		copy(blooms[i][:], bloomBuf[off:off+BloomBytes])
	}
	return blooms, nil
}
