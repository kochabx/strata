package fs

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestFileStreamWaitSharesOneCompletionAcrossCallers(t *testing.T) {
	cause := errors.New("scan failed")
	var calls atomic.Int32
	stream := strata.NewFileStream(nil, func() error {
		calls.Add(1)
		return cause
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if !errors.Is(stream.Wait(), cause) {
				t.Error("completion error lost")
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("completion called %d times", calls.Load())
	}
}
