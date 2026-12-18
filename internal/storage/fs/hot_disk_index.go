package fs

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
	"time"

	"golang.org/x/sys/unix"
)

const (
	hotDiskIdle       = 2 * time.Minute
	hotDiskMaxBytes   = 512 << 20
	hotDiskRecordSize = 32
)

type hotDiskRun struct {
	offset int64
	count  int
}

// Runs are immutable and share one anonymous file. Each run starts with a
// table of record offsets, followed by the variable-length records.
type hotDiskIndex struct {
	file *os.File
	runs []hotDiskRun
	size int64
}

func newHotDiskIndex() (*hotDiskIndex, error) {
	f, err := os.CreateTemp("", "strata-hot-index-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &hotDiskIndex{file: f}, nil
}

func (d *hotDiskIndex) borrow() (*hotDiskIndex, error) {
	fd, err := unix.FcntlInt(d.file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return &hotDiskIndex{file: os.NewFile(uintptr(fd), d.file.Name()), runs: d.runs, size: d.size}, nil
}

func (d *hotDiskIndex) appendRun(ctx context.Context, entries []hotIndexEntry) error {
	if len(entries) == 0 {
		return nil
	}
	offset := d.size + int64(8*len(entries))
	end := offset
	for _, e := range entries {
		end += int64(hotDiskRecordSize + len(e.name))
		if end > hotDiskMaxBytes {
			return errors.New("online file index exceeds disk budget")
		}
	}
	slices.SortFunc(entries, func(a, b hotIndexEntry) int { return cmp.Compare(a.name, b.name) })
	w := bufio.NewWriterSize(d.file, 64<<10)
	var record [hotDiskRecordSize]byte
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(record[:], uint64(offset))
		if _, err := w.Write(record[:8]); err != nil {
			return err
		}
		offset += int64(hotDiskRecordSize + len(e.name))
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
	d.runs = append(d.runs, hotDiskRun{d.size, len(entries)})
	d.size = end
	return nil
}

type hotDiskCursor struct {
	next      int64
	remaining int
	entry     hotIndexEntry
}

func (d *hotDiskIndex) offset(run hotDiskRun, i int) (int64, error) {
	var raw [8]byte
	_, err := d.file.ReadAt(raw[:], run.offset+int64(8*i))
	return int64(binary.LittleEndian.Uint64(raw[:])), err
}

func (d *hotDiskIndex) advance(c *hotDiskCursor) error {
	if c.remaining == 0 {
		return io.EOF
	}
	var raw [hotDiskRecordSize]byte
	if _, err := d.file.ReadAt(raw[:], c.next); err != nil {
		return err
	}
	n := int(binary.LittleEndian.Uint32(raw[:]))
	if n < 0 || n > hotDiskMaxBytes || c.next+hotDiskRecordSize+int64(n) > d.size {
		return errors.New("invalid online file index record")
	}
	name := make([]byte, n)
	if _, err := d.file.ReadAt(name, c.next+hotDiskRecordSize); err != nil {
		return err
	}
	c.entry = hotIndexEntry{
		name:     string(name),
		size:     int64(binary.LittleEndian.Uint64(raw[8:])),
		born:     int64(binary.LittleEndian.Uint64(raw[16:])),
		modified: time.Unix(int64(binary.LittleEndian.Uint64(raw[24:])), int64(binary.LittleEndian.Uint32(raw[4:]))),
	}
	c.next += int64(hotDiskRecordSize + n)
	c.remaining--
	return nil
}

func (d *hotDiskIndex) list(ctx context.Context, after string, visit func(hotIndexEntry) bool) error {
	cursors := make([]hotDiskCursor, 0, len(d.runs))
	for _, run := range d.runs {
		lo, hi := 0, run.count
		for lo < hi {
			if err := ctx.Err(); err != nil {
				return err
			}
			mid := lo + (hi-lo)/2
			offset, err := d.offset(run, mid)
			if err != nil {
				return err
			}
			cursor := hotDiskCursor{next: offset, remaining: 1}
			if err := d.advance(&cursor); err != nil {
				return err
			}
			if cursor.entry.name <= after {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == run.count {
			continue
		}
		offset, err := d.offset(run, lo)
		if err != nil {
			return err
		}
		cursor := hotDiskCursor{next: offset, remaining: run.count - lo}
		if err := d.advance(&cursor); err != nil {
			return err
		}
		cursors = append(cursors, cursor)
	}
	for len(cursors) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		first := 0
		for i := 1; i < len(cursors); i++ {
			if cursors[i].entry.name < cursors[first].entry.name {
				first = i
			}
		}
		if !visit(cursors[first].entry) {
			return nil
		}
		if cursors[first].remaining == 0 {
			cursors[first] = cursors[len(cursors)-1]
			cursors = cursors[:len(cursors)-1]
		} else if err := d.advance(&cursors[first]); err != nil {
			return err
		}
	}
	return nil
}
