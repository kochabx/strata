package restore

import (
	"fmt"
	"os"
)

// ReconcileOptions bounds temporary storage, including merge inputs and outputs.
// Zero byte limits disable their respective checks.
type ReconcileOptions struct {
	DiskSpace    DiskSpace
	TempDir      string
	MinFreeBytes int64
	MaxTempBytes int64
}

func DefaultReconcileOptions() ReconcileOptions {
	return ReconcileOptions{MinFreeBytes: 1 << 30, MaxTempBytes: 10 << 30}
}

type inventoryBudget struct {
	options ReconcileOptions
	used    int64
	peak    int64
}

type inventoryWriter struct {
	file   *os.File
	budget *inventoryBudget
}

func (w inventoryWriter) Write(p []byte) (int, error) {
	b := w.budget
	if b != nil {
		if b.options.MaxTempBytes > 0 && int64(len(p)) > b.options.MaxTempBytes-b.used {
			return 0, fmt.Errorf("reconcile temporary storage limit exceeded: used=%d next=%d limit=%d", b.used, len(p), b.options.MaxTempBytes)
		}
		if b.options.MinFreeBytes > 0 {
			available, err := b.options.DiskSpace(w.file)
			if err != nil {
				return 0, fmt.Errorf("inspect reconcile temporary space: %w", err)
			}
			if available < uint64(b.options.MinFreeBytes)+uint64(len(p)) {
				return 0, fmt.Errorf("reconcile temporary space below reserve: available=%d reserve=%d", available, b.options.MinFreeBytes)
			}
		}
	}
	n, err := w.file.Write(p)
	if b != nil {
		b.used += int64(n)
		b.peak = max(b.peak, b.used)
	}
	return n, err
}

func (b *inventoryBudget) remove(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	b.used -= info.Size()
	return nil
}
