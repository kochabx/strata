package storage

import (
	"fmt"
	"os"
	"sync"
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
	mu      sync.Mutex
	options ReconcileOptions
	used    int64
	peak    int64
}

type inventoryWriter struct {
	file       *os.File
	budget     *inventoryBudget
	sinceCheck int64
}

const inventorySpaceCheckInterval = 256 << 10

func (w *inventoryWriter) Write(p []byte) (int, error) {
	b := w.budget
	if b != nil {
		if err := b.checkAndPrepare(w.file, int64(len(p)), &w.sinceCheck); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(p)
	if b != nil && n > 0 {
		b.addUsed(int64(n))
		w.sinceCheck += int64(n)
	}
	return n, err
}

func (b *inventoryBudget) checkAndPrepare(file *os.File, next int64, sinceCheck *int64) error {
	b.mu.Lock()
	if b.options.MaxTempBytes > 0 && next > b.options.MaxTempBytes-b.used {
		used, limit := b.used, b.options.MaxTempBytes
		b.mu.Unlock()
		return fmt.Errorf("reconcile temporary storage limit exceeded: used=%d next=%d limit=%d", used, next, limit)
	}
	minFree, diskSpace := b.options.MinFreeBytes, b.options.DiskSpace
	b.mu.Unlock()

	if minFree > 0 && (*sinceCheck == 0 || *sinceCheck >= inventorySpaceCheckInterval) {
		available, err := diskSpace(file)
		if err != nil {
			return fmt.Errorf("inspect reconcile temporary space: %w", err)
		}
		if available < uint64(minFree)+uint64(next) {
			return fmt.Errorf("reconcile temporary space below reserve: available=%d reserve=%d", available, minFree)
		}
		*sinceCheck = 0
	}
	return nil
}

func (b *inventoryBudget) addUsed(n int64) {
	b.mu.Lock()
	b.used += n
	b.peak = max(b.peak, b.used)
	b.mu.Unlock()
}

func (b *inventoryBudget) remove(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	b.mu.Lock()
	b.used -= info.Size()
	b.mu.Unlock()
	return nil
}
