package ingest

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type memoryAudit struct {
	AuditStore
	jobs      map[string]strata.JobRecord
	reclaim   map[string]strata.ReclaimRecord
	createErr error
}

func (a *memoryAudit) SaveJob(_ context.Context, r strata.JobRecord) error {
	a.jobs[r.ID] = r
	return nil
}

func (a *memoryAudit) LoadJob(_ context.Context, id string) (*strata.JobRecord, error) {
	r, ok := a.jobs[id]
	if !ok {
		return nil, strata.ErrNotFound
	}
	return &r, nil
}

func (a *memoryAudit) CreateReclaim(_ context.Context, r *strata.ReclaimRecord) error {
	if a.createErr != nil {
		return a.createErr
	}
	r.Attempts = 1
	r.LeaseToken = "token"
	a.reclaim[r.ID] = *r
	return nil
}

func (a *memoryAudit) FinishReclaim(_ context.Context, r *strata.ReclaimRecord) error {
	a.reclaim[r.ID] = *r
	return nil
}

func (a *memoryAudit) ClaimReclaim(_ context.Context, id, machine string) (*strata.ReclaimRecord, error) {
	r, ok := a.reclaim[id]
	if !ok || r.MachineID != machine {
		return nil, strata.ErrArchiveBusy
	}
	r.Attempts++
	return &r, nil
}

func TestReclaimAuditFailurePreventsDeletion(t *testing.T) {
	repo := &protocolRepository{}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	service.audit = &memoryAudit{
		jobs:      map[string]strata.JobRecord{},
		reclaim:   map[string]strata.ReclaimRecord{},
		createErr: errors.New("database unavailable"),
	}
	if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source removed without reclaim intent: %v", err)
	}
}

func TestReclaimRetryUsesCommittedSnapshot(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged", true: "changed"}[changed], func(t *testing.T) {
			repo := &protocolRepository{}
			store := &protocolStore{objects: map[string][]byte{}}
			service, path := protocolService(t, repo, store, false)
			service.planner.sources["default"].StoreGroup = "mapped/app.log"
			audit := &memoryAudit{jobs: map[string]strata.JobRecord{}, reclaim: map[string]strata.ReclaimRecord{}}
			service.audit = audit
			original := service.processor
			service.processor = failingCleaner{original}
			summary, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}})
			if err != nil {
				t.Fatal(err)
			}
			if len(audit.reclaim) != 1 {
				t.Fatalf("records=%v", audit.reclaim)
			}
			var record strata.ReclaimRecord
			for _, r := range audit.reclaim {
				record = r
			}
			service.machineID = record.MachineID
			service.processor = original
			if changed {
				if err := os.WriteFile(path, []byte("different data"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			result, err := service.RetryReclaim(context.Background(), record.ID)
			if changed {
				if err == nil || result.Outcome != strata.ReclaimChanged {
					t.Fatalf("result=%+v err=%v", result, err)
				}
				if _, err := os.Stat(path); err != nil {
					t.Fatal("changed source removed")
				}
			} else {
				if err != nil || result.Outcome != strata.ReclaimDeleted {
					t.Fatalf("result=%+v err=%v", result, err)
				}
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatal("source retained")
				}
			}
			service.taskTracker = newJobTracker(withJobRetention(time.Nanosecond, 1))
			status, err := service.Status(context.Background(), summary.ID)
			if err != nil || status.Status != strata.JobComplete {
				t.Fatalf("durable task status=%+v err=%v", status, err)
			}
		})
	}
}

type unavailableJobAudit struct{ AuditStore }

func (unavailableJobAudit) SaveJob(context.Context, strata.JobRecord) error {
	return errors.New("audit unavailable")
}

func TestAuditFailureCancelsDiscoveryBeforeDraining(t *testing.T) {
	service, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	service.audit = unavailableJobAudit{}
	job, err := service.taskTracker.Create(archiveProgress{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	files := make(chan *strata.LockedFile)
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		close(files)
		done <- ctx.Err()
	}()
	stream := strata.NewFileStream(files, func() error { return <-done })
	if _, err := service.startArchiveTask(ctx, job.ID(), stream, &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()}, cancel); err == nil {
		t.Fatal("audit failure ignored")
	}
	if ctx.Err() == nil {
		t.Fatal("discovery not canceled")
	}
}

type failingRenewAudit struct {
	*memoryAudit
	renewErr       error
	finishCalls    int
	claimBlocking  chan struct{}
	claimEntered   chan struct{}
}

func (a *failingRenewAudit) ClaimReclaim(ctx context.Context, id, machine string) (*strata.ReclaimRecord, error) {
	if a.claimEntered != nil {
		close(a.claimEntered)
	}
	if a.claimBlocking != nil {
		<-a.claimBlocking
	}
	return a.memoryAudit.ClaimReclaim(ctx, id, machine)
}

func (a *failingRenewAudit) RenewReclaim(context.Context, string, string) error {
	return a.renewErr
}

func (a *failingRenewAudit) FinishReclaim(ctx context.Context, r *strata.ReclaimRecord) error {
	a.finishCalls++
	return a.memoryAudit.FinishReclaim(ctx, r)
}

func TestRetryReclaimRespectsShutdownAndLeaseLoss(t *testing.T) {
	service, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	audit := &failingRenewAudit{
		memoryAudit:   &memoryAudit{jobs: map[string]strata.JobRecord{}, reclaim: map[string]strata.ReclaimRecord{"r1": {ID: "r1", MachineID: service.machineID, SourceName: "default"}}},
		claimBlocking: make(chan struct{}),
		claimEntered:  make(chan struct{}),
	}
	service.audit = audit
	done := make(chan error, 1)
	go func() {
		_, err := service.RetryReclaim(context.Background(), "r1")
		done <- err
	}()
	<-audit.claimEntered
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- service.Stop(context.Background())
	}()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before RetryReclaim finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(audit.claimBlocking)
	if err := <-stopDone; err != nil {
		t.Fatalf("Stop error: %v", err)
	}
	<-done
}
