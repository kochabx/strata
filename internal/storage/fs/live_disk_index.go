package fs

import (
	"bufio"
	"cmp"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	liveDiskIdle       = 2 * time.Minute
	liveDiskMaxBytes   = 512 << 20
	liveDiskRecordSize = 32
	liveDiskReadBuf    = 32 << 10
)

type liveDiskRun struct {
	offset int64
	end    int64
	count  int
}

// Runs are immutable and share one anonymous file. Each run starts with a
// table of record offsets, followed by the variable-length records.
type liveDiskIndex struct {
	file *os.File
	runs []liveDiskRun
	size int64
}

func newLiveDiskIndex() (*liveDiskIndex, error) {
	f, err := os.CreateTemp("", "strata-live-index-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &liveDiskIndex{file: f}, nil
}

func (d *liveDiskIndex) borrow() (*liveDiskIndex, error) {
	fd, err := unix.FcntlInt(d.file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return &liveDiskIndex{file: os.NewFile(uintptr(fd), d.file.Name()), runs: d.runs, size: d.size}, nil
}

func (d *liveDiskIndex) appendRun(ctx context.Context, entries []liveIndexEntry) error {
	if len(entries) == 0 {
		return nil
	}
	offset := d.size + int64(8*len(entries))
	end := offset
	for _, e := range entries {
		end += int64(liveDiskRecordSize + len(e.name))
		if end > liveDiskMaxBytes {
			return errors.New("online file index exceeds disk budget")
		}
	}
	slices.SortFunc(entries, func(a, b liveIndexEntry) int { return cmp.Compare(a.name, b.name) })
	w := bufio.NewWriterSize(d.file, 64<<10)
	var record [liveDiskRecordSize]byte
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(record[:], uint64(offset))
		if _, err := w.Write(record[:8]); err != nil {
			return err
		}
		offset += int64(liveDiskRecordSize + len(e.name))
	}
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(record[0:], uint32(len(e.name)))
		binary.LittleEndian.PutUint32(record[4:], uint32(e.modified.Nanosecond()))
		binary.LittleEndian.PutUint64(record[8:], uint64(e.size))
		binary.LittleEndian.PutUint64(record[16:], uint64(e.born))
		binary.LittleEndian.PutUint64(record[24:], uint64(e.modified.Unix()))
		if _, err := w.Write(record[:]); err != nil {
			return err
		}
		if _, err := w.WriteString(e.name); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	d.runs = append(d.runs, liveDiskRun{offset: d.size, end: end, count: len(entries)})
	d.size = end
	return nil
}

type liveDiskCursor struct {
	br        *bufio.Reader
	remaining int
	entry     liveIndexEntry
	nameBuf   []byte
}

func (d *liveDiskIndex) offset(run liveDiskRun, i int) (int64, error) {
	var raw [8]byte
	_, err := d.file.ReadAt(raw[:], run.offset+int64(8*i))
	return int64(binary.LittleEndian.Uint64(raw[:])), err
}

func (d *liveDiskIndex) readAtEntry(offset int64, scratch *[]byte) (liveIndexEntry, error) {
	var raw [liveDiskRecordSize]byte
	if _, err := d.file.ReadAt(raw[:], offset); err != nil {
		return liveIndexEntry{}, err
	}
	n := int(binary.LittleEndian.Uint32(raw[:]))
	if n < 0 || n > liveDiskMaxBytes || offset+liveDiskRecordSize+int64(n) > d.size {
		return liveIndexEntry{}, errors.New("invalid online file index record")
	}
	if cap(*scratch) < n {
		*scratch = make([]byte, n)
	} else {
		*scratch = (*scratch)[:n]
	}
	if _, err := d.file.ReadAt(*scratch, offset+liveDiskRecordSize); err != nil {
		return liveIndexEntry{}, err
	}
	return decodeDiskEntry(raw, string(*scratch)), nil
}

func decodeDiskEntry(raw [liveDiskRecordSize]byte, name string) liveIndexEntry {
	return liveIndexEntry{
		name:     name,
		size:     int64(binary.LittleEndian.Uint64(raw[8:])),
		born:     int64(binary.LittleEndian.Uint64(raw[16:])),
		modified: time.Unix(int64(binary.LittleEndian.Uint64(raw[24:])), int64(binary.LittleEndian.Uint32(raw[4:]))),
	}
}

func (d *liveDiskIndex) advance(c *liveDiskCursor) error {
	if c.remaining == 0 {
		return io.EOF
	}
	var raw [liveDiskRecordSize]byte
	if _, err := io.ReadFull(c.br, raw[:]); err != nil {
		return err
	}
	n := int(binary.LittleEndian.Uint32(raw[:]))
	if n < 0 || n > liveDiskMaxBytes {
		return errors.New("invalid online file index record")
	}
	if cap(c.nameBuf) < n {
		c.nameBuf = make([]byte, n)
	} else {
		c.nameBuf = c.nameBuf[:n]
	}
	if _, err := io.ReadFull(c.br, c.nameBuf); err != nil {
		return err
	}
	c.entry = decodeDiskEntry(raw, string(c.nameBuf))
	c.remaining--
	return nil
}

type liveDiskHeap []*liveDiskCursor

func (h liveDiskHeap) Len() int           { return len(h) }
func (h liveDiskHeap) Less(i, j int) bool { return h[i].entry.name < h[j].entry.name }
func (h liveDiskHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *liveDiskHeap) Push(x any)        { *h = append(*h, x.(*liveDiskCursor)) }
func (h *liveDiskHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

var liveDiskReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, liveDiskReadBuf) }}

func (d *liveDiskIndex) list(ctx context.Context, after string, visit func(liveIndexEntry) bool) error {
	cursors := make(liveDiskHeap, 0, len(d.runs))
	defer func() {
		for _, c := range cursors {
			c.br.Reset(nil)
			liveDiskReaders.Put(c.br)
		}
	}()
	var scratch []byte
	for _, run := range d.runs {
		lo := 0
		if after != "" {
			hi := run.count
			for lo < hi {
				if err := ctx.Err(); err != nil {
					return err
				}
				mid := lo + (hi-lo)/2
				offset, err := d.offset(run, mid)
				if err != nil {
					return err
				}
				entry, err := d.readAtEntry(offset, &scratch)
				if err != nil {
					return err
				}
				if entry.name <= after {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
		}
		if lo == run.count {
			continue
		}
		offset, err := d.offset(run, lo)
		if err != nil {
			return err
		}
		sr := io.NewSectionReader(d.file, offset, run.end-offset)
		br := liveDiskReaders.Get().(*bufio.Reader)
		br.Reset(sr)
		cursor := &liveDiskCursor{
			br:        br,
			remaining: run.count - lo,
		}
		if err := d.advance(cursor); err != nil {
			br.Reset(nil)
			liveDiskReaders.Put(br)
			return err
		}
		cursors = append(cursors, cursor)
	}
	heap.Init(&cursors)
	for len(cursors) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := cursors[0]
		if !visit(top.entry) {
			return nil
		}
		if top.remaining == 0 {
			heap.Pop(&cursors)
		} else {
			if err := d.advance(top); err != nil {
				return err
			}
			heap.Fix(&cursors, 0)
		}
	}
	return nil
}
