package restore

import (
	"context"
	"fmt"
	"os"
)

// spaceWriter checks the actual output filesystem, covering downloads and the
// growing merged output. Checks are amortized over 1 MiB, with a reserve margin.
type spaceWriter struct {
	diskSpace DiskSpace
	ctx       context.Context
	file      *os.File
	minFree   int64
	remaining int
	budget    *tempBudget
	name      string
}

func (w *spaceWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		if err := w.ctx.Err(); err != nil {
			return written, context.Cause(w.ctx)
		}
		if w.minFree > 0 && w.remaining <= 0 {
			available, err := w.diskSpace(w.file)
			if err != nil {
				return written, fmt.Errorf("inspect restore disk space: %w", err)
			}
			const margin = 1 << 20
			if available < uint64(w.minFree)+margin {
				return written, fmt.Errorf("restore disk space below reserve: available=%d reserve=%d", available, w.minFree)
			}
			w.remaining = margin
		}
		size := len(p)
		if w.minFree > 0 {
			size = min(size, w.remaining)
		}
		if w.budget != nil {
			if err := w.budget.reserve(w.name, int64(size)); err != nil {
				return written, err
			}
		}
		n, err := w.file.Write(p[:size])
		if w.budget != nil {
			w.budget.refund(w.name, int64(size-n))
		}
		written += n
		p = p[n:]
		w.remaining -= n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}
