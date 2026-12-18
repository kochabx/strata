package restore

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

// External merge sort bounds both memory (2048 keys) and open files (16 runs).
// JSON encoding preserves keys containing whitespace or newlines.
type inventorySorter struct {
	dir      string
	chunk    []string
	runs     []string
	sequence int
	budget   *inventoryBudget
}

func newInventorySorter(dir string) *inventorySorter { return &inventorySorter{dir: dir} }

func (s *inventorySorter) add(key string) error {
	if key == "" {
		return fmt.Errorf("inventory contains an empty object key")
	}
	s.chunk = append(s.chunk, key)
	if len(s.chunk) >= 2048 {
		return s.flush()
	}
	return nil
}

func (s *inventorySorter) nextPath() string {
	s.sequence++
	return filepath.Join(s.dir, fmt.Sprintf("%d.jsonl", s.sequence))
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
	w := bufio.NewWriter(inventoryWriter{f, s.budget})
	encoder := jsontext.NewEncoder(w)
	var previous string
	for _, key := range s.chunk {
		if key == previous {
			continue
		}
		if err = json.MarshalEncode(encoder, key); err != nil {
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
	return nil
}

type sortedKeys struct {
	file    *os.File
	decoder *jsontext.Decoder
}

func openSortedKeys(path string) (*sortedKeys, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &sortedKeys{f, jsontext.NewDecoder(bufio.NewReader(f))}, nil
}

func (s *sortedKeys) next() (string, error) {
	var key string
	err := json.UnmarshalDecode(s.decoder, &key)
	return key, err
}

type mergeKey struct {
	key string
	run int
}

type keyHeap []mergeKey

func (h keyHeap) Len() int { return len(h) }

func (h keyHeap) Less(i, j int) bool { return h[i].key < h[j].key }

func (h keyHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *keyHeap) Push(v any) { *h = append(*h, v.(mergeKey)) }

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
	w := bufio.NewWriter(inventoryWriter{out, budget})
	encoder := jsontext.NewEncoder(w)
	var previous string
	for h.Len() > 0 {
		if err = ctx.Err(); err != nil {
			break
		}
		item := heap.Pop(h).(mergeKey)
		if item.key != previous {
			if err = json.MarshalEncode(encoder, item.key); err != nil {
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
		if err = f.Close(); err != nil {
			return nil, err
		}
		s.runs = []string{path}
	}
	for len(s.runs) > 1 {
		next := []string{}
		for start := 0; start < len(s.runs); start += 16 {
			group := s.runs[start:min(start+16, len(s.runs))]
			path := s.nextPath()
			if err := mergeInventory(ctx, group, path, s.budget); err != nil {
				return nil, err
			}
			for _, old := range group {
				if err := s.remove(old); err != nil {
					return nil, err
				}
			}
			next = append(next, path)
		}
		s.runs = next
	}
	return openSortedKeys(s.runs[0])
}

func (s *inventorySorter) remove(path string) error {
	if s.budget != nil {
		return s.budget.remove(path)
	}
	return os.Remove(path)
}
