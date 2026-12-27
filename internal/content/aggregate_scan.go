package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// ScanAggregateFrom combines byte-limited slices of one file using the same
// open stream. Next points to the first uncounted line if the deadline is reached.
func (r *Reader) ScanAggregateFrom(ctx context.Context, pos Position, opts ScanOptions) (ScanResult, error) {
	if opts.Aggregate == nil {
		return ScanResult{}, fmt.Errorf("aggregation scan requires an extractor")
	}
	if !opts.Deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, opts.Deadline)
		defer cancel()
	}
	if r.kind == KindSeekable && opts.Query != nil && opts.Query.CanBloomPrune(opts.Redactor, opts.Source) &&
		len(r.frameBlooms) == len(r.frames) && len(r.frames) > 1 {
		return r.scanAggregateFramesWithBloom(ctx, pos, opts)
	}
	src, err := r.openAt(ctx, pos.Offset)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ScanResult{Next: new(pos)}, nil
		}
		return ScanResult{}, err
	}
	defer src.Close()
	return scanAggregateReader(ctx, src, pos, opts)
}

// ScanAggregateStream aggregates a full plain or seekable-zstd object
// sequentially from offset 0.
func ScanAggregateStream(ctx context.Context, src io.ReadCloser, compressed bool, opts ScanOptions) (ScanResult, error) {
	if opts.Aggregate == nil {
		_ = src.Close()
		return ScanResult{}, fmt.Errorf("aggregation scan requires an extractor")
	}
	if !opts.Deadline.IsZero() {
		if !time.Now().Before(opts.Deadline) {
			_ = src.Close()
			return ScanResult{Next: new(Position{})}, nil
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, opts.Deadline)
		defer cancel()
	}
	rc := src
	if compressed {
		var err error
		rc, err = newDecodeCloser(src)
		if err != nil {
			return ScanResult{}, err
		}
	}
	defer rc.Close()
	return scanAggregateReader(ctx, rc, Position{}, opts)
}

func scanAggregateReader(ctx context.Context, src io.Reader, pos Position, opts ScanOptions) (ScanResult, error) {
	opts.aggregateInto = NewAggregator(opts.Aggregate.Keys(), opts.MaxGroups, opts.IncludeSample)
	var out ScanResult
	br := bufio.NewReaderSize(strata.ContextReader(ctx, src), scanBufferSize)
	for {
		if !opts.Deadline.IsZero() && !time.Now().Before(opts.Deadline) {
			out.Next = new(pos)
			break
		}
		slice, err := scanBuffered(ctx, br, pos, opts, newContextRing(0))
		if errors.Is(err, context.DeadlineExceeded) {
			out.Next = new(pos)
			break
		}
		if err != nil {
			return ScanResult{}, err
		}
		out.Scanned += slice.Scanned
		if slice.Next == nil {
			break
		}
		if *slice.Next == pos {
			out.Next = slice.Next
			break
		}
		if slice.Next.Offset <= pos.Offset {
			return ScanResult{}, fmt.Errorf("aggregation scan did not advance at byte %d", pos.Offset)
		}
		pos = *slice.Next
	}
	out.Aggregate = new(opts.aggregateInto.Snapshot(0))
	return out, nil
}

func (r *Reader) scanAggregateFramesWithBloom(ctx context.Context, start Position, opts ScanOptions) (ScanResult, error) {
	firstIdx := 0
	if start.Offset > 0 {
		firstIdx = sort.Search(len(r.frames), func(i int) bool {
			return r.frames[i].Start+r.frames[i].DecompressedSize > start.Offset
		})
		if firstIdx == len(r.frames) {
			agg := NewAggregator(opts.Aggregate.Keys(), opts.MaxGroups, opts.IncludeSample)
			return ScanResult{Aggregate: new(agg.Snapshot(0))}, nil
		}
	}

	var skippedBytes int64
	candidates := make([]int, 0, min(len(r.frames)-firstIdx, 32))
	for i := firstIdx; i < len(r.frames); i++ {
		if i > firstIdx || start.Offset <= r.frames[i].Start {
			if !opts.Query.MayMatchBloom(&r.frameBlooms[i], opts.Redactor, opts.Source) {
				if opts.SkippedFrames != nil {
					opts.SkippedFrames.Add(1)
				}
				skippedBytes += r.frames[i].DecompressedSize
				continue
			}
		}
		candidates = append(candidates, i)
	}

	agg := NewAggregator(opts.Aggregate.Keys(), opts.MaxGroups, opts.IncludeSample)
	if len(candidates) == 0 {
		return ScanResult{Scanned: skippedBytes, Aggregate: new(agg.Snapshot(0))}, nil
	}

	const maxPrefetch = 4
	type decodedCandidate struct {
		idx  int
		data []byte
		buf  *[]byte
		err  error
	}
	prefetchCtx, cancelPrefetch := context.WithCancel(ctx)
	defer cancelPrefetch()

	ch := make(chan chan decodedCandidate, maxPrefetch)
	go func() {
		defer close(ch)
		for _, ci := range candidates {
			if prefetchCtx.Err() != nil {
				return
			}
			slot := make(chan decodedCandidate, 1)
			select {
			case ch <- slot:
			case <-prefetchCtx.Done():
				return
			}
			go func(idx int, res chan decodedCandidate) {
				data, buf, err := decodeFrame(prefetchCtx, r.ra, r.frames[idx])
				res <- decodedCandidate{idx: idx, data: data, buf: buf, err: err}
			}(ci, slot)
		}
	}()
	drain := func() {
		cancelPrefetch()
		go func() {
			for slot := range ch {
				if d := <-slot; d.buf != nil {
					decodedFrames.Put(d.buf)
				}
			}
		}()
	}

	var out ScanResult
	frameOpts := opts
	frameOpts.aggregateInto = agg
	frameOpts.MaxBytes = 0

	var sr bytes.Reader
	br := scanReaders.Get().(*bufio.Reader)
	defer func() {
		br.Reset(nil)
		scanReaders.Put(br)
	}()

	for slot := range ch {
		d := <-slot
		i := d.idx
		frame := r.frames[i]
		if !opts.Deadline.IsZero() && !time.Now().Before(opts.Deadline) {
			if d.buf != nil {
				decodedFrames.Put(d.buf)
			}
			drain()
			pos := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
			if i == firstIdx && start.Offset > frame.Start {
				pos = start
			}
			out.Next = &pos
			out.Aggregate = new(agg.Snapshot(0))
			return out, nil
		}
		if d.err != nil {
			if d.buf != nil {
				decodedFrames.Put(d.buf)
			}
			drain()
			if errors.Is(d.err, context.DeadlineExceeded) {
				pos := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
				if i == firstIdx && start.Offset > frame.Start {
					pos = start
				}
				out.Next = &pos
				out.Aggregate = new(agg.Snapshot(0))
				return out, nil
			}
			return ScanResult{}, d.err
		}

		frameStart := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
		data := d.data
		if i == firstIdx && start.Offset > frame.Start {
			drop := min(int64(len(data)), start.Offset-frame.Start)
			data = data[drop:]
			frameStart = start
		}
		sr.Reset(data)
		br.Reset(strata.ContextReader(ctx, &sr))
		slice, err := scanBuffered(ctx, br, frameStart, frameOpts, newContextRing(0))
		if d.buf != nil {
			decodedFrames.Put(d.buf)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			drain()
			pos := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
			if i == firstIdx && start.Offset > frame.Start {
				pos = start
			}
			out.Next = &pos
			out.Aggregate = new(agg.Snapshot(0))
			return out, nil
		}
		if err != nil {
			drain()
			return ScanResult{}, err
		}
		out.Scanned += slice.Scanned
		if slice.Next != nil {
			drain()
			out.Next = slice.Next
			out.Aggregate = new(agg.Snapshot(0))
			return out, nil
		}
	}
	out.Scanned += skippedBytes
	out.Aggregate = new(agg.Snapshot(0))
	return out, nil
}
