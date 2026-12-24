package storage

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

// External merge sort bounds both memory (4 MiB / 65536 keys) and open files
// (16 runs). Binary length-prefixed encoding preserves arbitrary key bytes.
const (
	maxSortChunkBytes = 4 << 20
	maxSortChunkKeys  = 65536
)

type inventorySorter struct {
	dir        string
	chunk      []string
	chunkBytes int64
	runs       []string
	sequence   int
	budget     *inventoryBudget
}

func newInventorySorter(dir string) *inventorySorter { return &inventorySorter{dir: dir} }

func (s *inventorySorter) add(key string) error {
	if key == "" {
		return fmt.Errorf("inventory contains an empty object key")
	}
	s.chunk = append(s.chunk, key)
	s.chunkBytes += int64(len(key)) + 4
	if s.chunkBytes >= maxSortChunkBytes || len(s.chunk) >= maxSortChunkKeys {
		return s.flush()
	}
	return nil
}

func (s *inventorySorter) nextPath() string {
	s.sequence++
	return filepath.Join(s.dir, fmt.Sprintf("%d.bin", s.sequence))
}

func writeBinaryKey(w *bufio.Writer, lenBuf *[4]byte, key string) error {
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(key)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := w.WriteString(key)
	return err
}

func (s *inventorySorter) flush() error {
	if len(s.chunk) == 0 {
		return nil
	}
	slices.Sort(s.chunk)
	path := s.nextPath()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(&inventoryWriter{file: f, budget: s.budget}, 64<<10)
	var lenBuf [4]byte
	var previous string
	for _, key := range s.chunk {
		if key == previous {
			continue
		}
		if err = writeBinaryKey(w, &lenBuf, key); err != nil {
			break
		}
		previous = key
	}
	if err == nil {
		err = w.Flush()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	s.runs = append(s.runs, path)
	s.chunk = nil
	s.chunkBytes = 0
	return nil
}

type sortedKeys struct {
	file   *os.File
	reader *bufio.Reader
	lenBuf [4]byte
	buf    []byte
}

func openSortedKeys(path string) (*sortedKeys, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &sortedKeys{file: f, reader: bufio.NewReaderSize(f, 32<<10)}, nil
}

func (s *sortedKeys) next() (string, error) {
	if _, err := io.ReadFull(s.reader, s.lenBuf[:]); err != nil {
		return "", err
	}
	n := int(binary.LittleEndian.Uint32(s.lenBuf[:]))
	if cap(s.buf) < n {
		s.buf = make([]byte, n)
	} else {
		s.buf = s.buf[:n]
	}
	if _, err := io.ReadFull(s.reader, s.buf); err != nil {
		if err == io.EOF {
			return "", io.ErrUnexpectedEOF
		}
		return "", err
	}
	return string(s.buf), nil
}

type mergeKey struct {
	key string
	run int
}

type keyHeap []mergeKey

func (h keyHeap) Len() int           { return len(h) }
func (h keyHeap) Less(i, j int) bool { return h[i].key < h[j].key }
func (h keyHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *keyHeap) Push(v any)        { *h = append(*h, v.(mergeKey)) }
func (h *keyHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	*h = old[:n-1]
	return v
}

func mergeInventory(ctx context.Context, paths []string, target string, budget *inventoryBudget) error {
	readers := make([]*sortedKeys, 0, len(paths))
	defer func() {
		for _, r := range readers {
			_ = r.file.Close()
		}
	}()
	h := &keyHeap{}
	for i, path := range paths {
		r, err := openSortedKeys(path)
		if err != nil {
			return err
		}
		readers = append(readers, r)
		key, err := r.next()
		if err == nil {
			heap.Push(h, mergeKey{key, i})
		} else if err != io.EOF {
			return err
		}
	}
	out, err := os.Create(target)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(&inventoryWriter{file: out, budget: budget}, 64<<10)
	var lenBuf [4]byte
	var previous string
	for h.Len() > 0 {
		if err = ctx.Err(); err != nil {
			break
		}
		item := heap.Pop(h).(mergeKey)
		if item.key != previous {
			if err = writeBinaryKey(w, &lenBuf, item.key); err != nil {
				break
			}
			previous = item.key
		}
		var next string
		next, err = readers[item.run].next()
		if err == nil {
			heap.Push(h, mergeKey{next, item.run})
		} else if err == io.EOF {
			err = nil
		} else {
			break
		}
	}
	if err == nil {
		err = w.Flush()
	}
	closeErr := out.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func (s *inventorySorter) finish(ctx context.Context) (*sortedKeys, error) {
	if err := s.flush(); err != nil {
		return nil, err
	}
	if len(s.runs) == 0 {
		path := s.nextPath()
		f, err := os.Create(path)
		if err != nil {
			return nil, err
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		return openSortedKeys(path)
	}
	const maxOpenRuns = 16
	for len(s.runs) > 1 {
		nextRuns := make([]string, 0, (len(s.runs)+maxOpenRuns-1)/maxOpenRuns)
		for i := 0; i < len(s.runs); i += maxOpenRuns {
			batch := s.runs[i:min(i+maxOpenRuns, len(s.runs))]
			if len(batch) == 1 {
				nextRuns = append(nextRuns, batch[0])
				continue
			}
			target := s.nextPath()
			if err := mergeInventory(ctx, batch, target, s.budget); err != nil {
				return nil, err
			}
			for _, run := range batch {
				if s.budget != nil {
					if err := s.budget.remove(run); err != nil {
						return nil, err
					}
				} else if err := os.Remove(run); err != nil {
					return nil, err
				}
			}
			nextRuns = append(nextRuns, target)
		}
		s.runs = nextRuns
	}
	return openSortedKeys(s.runs[0])
}
