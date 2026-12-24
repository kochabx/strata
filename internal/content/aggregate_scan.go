package content

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// ScanAggregateFrom combines byte-limited slices of one file using the same
// open stream. Next points to the first uncounted line if the deadline is reached.
func (r *Reader) ScanAggregateFrom(ctx context.Context, pos Position, opts ScanOptions) (ScanResult, error) {
	if opts.Aggregate == nil {
		return ScanResult{}, fmt.Errorf("aggregation scan requires an extractor")
	}
	opts.aggregateInto = NewAggregator(opts.Aggregate.Keys(), opts.MaxGroups, opts.IncludeSample)
	var out ScanResult
	if !opts.Deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, opts.Deadline)
		defer cancel()
	}
	src, err := r.openAt(ctx, pos.Offset)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ScanResult{Next: new(pos)}, nil
		}
		return ScanResult{}, err
	}
	defer src.Close()

	br := bufio.NewReaderSize(strata.ContextReader(ctx, src), 64<<10)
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
