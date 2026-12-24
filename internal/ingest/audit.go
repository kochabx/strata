package ingest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
	"uuid"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
)

type Option func(*Service)

// WithDiskUsage injects the reader used to recheck disk pressure before reclaim.
const (
	auditOperationTimeout = 10 * time.Second
	jobHeartbeatInterval  = 30 * time.Second
)

func WithDiskUsage(reader strata.DiskUsageReader) Option {
	return func(s *Service) { s.diskUsage = reader }
}

func WithAudit(store AuditStore, machineID string) Option {
	return func(s *Service) {
		s.audit = store
		s.machineID = machineID
	}
}

func jobFromSnapshot(snapshot jobSnapshot) *strata.Job {
	return &strata.Job{
		Status:     snapshot.Status,
		CreatedAt:  snapshot.CreatedAt,
		StartedAt:  snapshot.StartedAt,
		FinishedAt: snapshot.FinishedAt,
		Total:      snapshot.Progress.Total,
		Completed:  snapshot.Progress.Completed,
		Stats:      snapshot.Progress.stats(),
		Error:      snapshot.Error,
	}
}

func (s *Service) persistJob(ctx context.Context, id string) error {
	if s.audit == nil {
		return nil
	}
	snapshot, err := s.taskTracker.Snapshot(id)
	if err != nil {
		return err
	}
	// Idle scheduled runs only update in-memory metrics; once a run has been
	// written it is always finalized so no stale row is left behind.
	if quietScheduledRun(snapshot) {
		if _, written := s.persisted.Load(id); !written {
			return nil
		}
	}
	s.persisted.Store(id, struct{}{})
	if isTerminal(snapshot.Status) {
		defer s.persisted.Delete(id)
	}
	ctx, cancel := context.WithTimeout(ctx, auditOperationTimeout)
	defer cancel()
	return s.audit.SaveJob(ctx, strata.JobRecord{
		ID:        id,
		MachineID: s.machineID,
		UpdatedAt: snapshot.CapturedAt,
		Job:       *jobFromSnapshot(snapshot),
	})
}

// quietScheduledRun is a scheduled or disk-pressure run that has uploaded and
// reclaimed nothing and has seen no error. Manual runs are always audited.
func quietScheduledRun(snapshot jobSnapshot) bool {
	progress := snapshot.Progress
	if progress.Mode != strata.ArchiveModeScheduled && progress.Mode != strata.ArchiveModeDiskPressure {
		return false
	}
	if snapshot.Status == strata.JobFailed || snapshot.Status == strata.JobCanceled || snapshot.Error != "" {
		return false
	}
	stats, reclaim := progress.Stats, progress.Stats.Reclaim
	return stats.Pushed == 0 && stats.Deleted == 0 && stats.Failed == 0 && stats.ScanErrors == 0 &&
		reclaim.Deleted == 0 && reclaim.Failed == 0 && reclaim.Changed == 0 && reclaim.Missing == 0 && len(reclaim.Issues) == 0
}

func (s *Service) persistFinalJob(ctx context.Context, id string) {
	ctx, stop := pipeline.JoinContexts(context.WithoutCancel(ctx), s.finalCtx)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, auditOperationTimeout)
	defer cancel()
	if err := s.persistJob(ctx, id); err != nil {
		log.Error("Persist archive job failed", "error", err, "task_id", id)
		s.observations.auditFailure()
	}
}

func (s *Service) reclaimArchived(ctx context.Context, taskID string, file *strata.PreparedArchive) strata.ReclaimResult {
	if !file.Delete {
		return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimPolicyDisabled}
	}
	if s.audit == nil {
		return s.processor.RemoveSource(ctx, file)
	}
	record := &strata.ReclaimRecord{
		ID:          uuid.NewV7().String(),
		TaskID:      taskID,
		MachineID:   file.Entry.MachineID,
		SourceName:  file.Entry.SourceName,
		Name:        file.Entry.Name,
		Path:        file.OriginalFile.SourcePath,
		Fingerprint: file.Entry.Fingerprint,
		ObjectKey:   file.ObjectKey,
		Phase:       strata.ReclaimPhaseArchived,
	}
	auditCtx, stopAudit := context.WithTimeout(ctx, auditOperationTimeout)
	err := s.audit.CreateReclaim(auditCtx, record)
	stopAudit()
	if err != nil {
		s.observations.auditFailure()
		return strata.ReclaimResult{Outcome: strata.ReclaimFailed, Reason: strata.ReclaimAuditFailed, Err: err}
	}
	result := s.processor.RemoveSource(ctx, file)
	if err := s.finishReclaim(ctx, record, result); err != nil {
		log.Error("Persist reclaim result failed; intent retained for retry", "error", err, "reclaim_id", record.ID)
		s.observations.auditFailure()
	}
	return result
}

func (s *Service) finishReclaim(ctx context.Context, record *strata.ReclaimRecord, result strata.ReclaimResult) error {
	record.Outcome, record.Reason, record.Error = result.Outcome, result.Reason, ""
	if result.Err != nil {
		record.Error = result.Err.Error()
	}
	joined, stopJoin := s.cleanupContext(ctx)
	defer stopJoin()
	ctx, cancel := context.WithTimeout(joined, auditOperationTimeout)
	defer cancel()
	return s.audit.FinishReclaim(ctx, record)
}

// RetryReclaim never trusts an old local path alone: current rules, producer,
// committed reference, remote existence and the sampled snapshot must all match.
func (s *Service) RetryReclaim(ctx context.Context, id string) (*strata.ReclaimRecord, error) {
	if s.audit == nil {
		return nil, fmt.Errorf("reclaim audit is unavailable")
	}
	finish, accepted := s.tasks.Start()
	if !accepted {
		return nil, context.Canceled
	}
	defer finish()
	ctx, cancelTask := s.tasks.Context(ctx)
	defer cancelTask()
	record, err := s.audit.ClaimReclaim(ctx, id, s.machineID)
	if err != nil {
		return nil, err
	}
	workCtx, cancel := context.WithCancelCause(ctx)
	var done <-chan struct{}
	if renewer, ok := s.audit.(ReclaimLeaseRenewer); ok {
		done = keepLease(workCtx, cancel, strata.ArchiveLeaseRenewInterval, func(renewCtx context.Context) error {
			return renewer.RenewReclaim(renewCtx, record.ID, record.LeaseToken)
		})
	} else {
		ch := make(chan struct{})
		close(ch)
		done = ch
	}
	result := s.retryReclaim(workCtx, record)
	cancel(nil)
	<-done
	if leaseCause := context.Cause(workCtx); leaseCause != nil && !errors.Is(leaseCause, context.Canceled) {
		return record, errors.Join(leaseCause, result.Err)
	}
	err = s.finishReclaim(ctx, record, result)
	return record, errors.Join(err, result.Err)
}

func (s *Service) retryReclaim(ctx context.Context, r *strata.ReclaimRecord) strata.ReclaimResult {
	changed := func(err error) strata.ReclaimResult {
		return strata.ReclaimResult{Outcome: strata.ReclaimChanged, Reason: strata.ReclaimSourceChanged, Err: err}
	}
	source := s.planner.sourceByName(r.SourceName)
	if source == nil || !source.Policy.DeleteSource {
		return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimPolicyDisabled}
	}
	if info, err := os.Stat(r.Path); err == nil && info.IsDir() {
		return changed(strata.ErrFileChanged)
	}
	// Discover resolves containment, symlinks and regular-file restrictions.
	stream, err := s.planner.Discover(ctx, &Command{
		Mode:       strata.ArchiveModeOnDemand,
		SourceName: r.SourceName,
		Paths:      []string{r.Path},
	})
	if errors.Is(err, os.ErrNotExist) {
		return strata.ReclaimResult{Outcome: strata.ReclaimMissing, Reason: strata.ReclaimAlreadyMissing}
	}
	if err != nil {
		return changed(err)
	}
	var result = strata.ReclaimResult{Outcome: strata.ReclaimMissing, Reason: strata.ReclaimAlreadyMissing}
	for locked := range stream.Files {
		if locked.File.MachineID != r.MachineID || locked.File.SourceName != r.SourceName {
			locked.Release()
			result = changed(strata.ErrFileChanged)
			continue
		}
		plan, err := s.planner.Plan(locked.File)
		if err != nil || !plan.Upload {
			locked.Release()
			result = changed(fmt.Errorf("source no longer matches upload rules"))
			continue
		}
		prepared, err := s.planner.Prepare(ctx, &plan, s.processor, locked.ReleaseFunc())
		if err != nil {
			result = strata.ReclaimResult{Outcome: strata.ReclaimFailed, Reason: strata.ReclaimOpenFailed, Err: err}
			continue
		}
		func() {
			defer prepared.Close()
			if prepared.Entry.Name != r.Name || prepared.Entry.Fingerprint != r.Fingerprint {
				result = changed(strata.ErrFileChanged)
				return
			}
			reservation, err := s.repo.FindByIdentity(ctx, prepared.Entry.Identity())
			if err != nil || reservation.State != strata.ArchiveCommitted || reservation.Object.Key != r.ObjectKey {
				result = changed(fmt.Errorf("committed archive reference changed: %v", err))
				return
			}
			exists, err := s.storage.Exists(ctx, r.ObjectKey)
			if err != nil || !exists {
				result = strata.ReclaimResult{
					Outcome: strata.ReclaimFailed,
					Reason:  strata.ReclaimVerifyFailed,
					Err:     fmt.Errorf("archive object unavailable: exists=%v: %v", exists, err),
				}
				return
			}
			prepared.ObjectKey = r.ObjectKey
			result = s.processor.RemoveSource(ctx, prepared)
		}()
	}
	err = stream.Wait()
	if result.Outcome == strata.ReclaimDeleted {
		return result
	}
	if errors.Is(err, os.ErrNotExist) {
		result = strata.ReclaimResult{Outcome: strata.ReclaimMissing, Reason: strata.ReclaimAlreadyMissing}
	} else if err != nil {
		result = strata.ReclaimResult{Outcome: strata.ReclaimFailed, Reason: strata.ReclaimVerifyFailed, Err: err}
	}
	return result
}

func (s *Service) heartbeat(ctx context.Context, id string) func() {
	if s.audit == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(jobHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				operation, stop := context.WithTimeout(ctx, auditOperationTimeout)
				if err := s.persistJob(operation, id); err != nil {
					log.Error("Archive heartbeat failed", "error", err, "task_id", id)
					s.observations.auditFailure()
				}
				stop()
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// Excluded-file failures are audit-only: a later scan reevaluates their current
// retention rule instead of replaying a stale deletion request.
func (s *Service) auditExcluded(
	ctx context.Context,
	taskID string,
	file *strata.SourceFile,
	result strata.ReclaimResult,
) {
	// Only outcomes that may need a retry are audited.
	retry := result.Outcome == strata.ReclaimFailed ||
		result.Outcome == strata.ReclaimCanceled ||
		result.Outcome == strata.ReclaimChanged
	if s.audit == nil || !retry {
		return
	}
	record := &strata.ReclaimRecord{
		ID:         uuid.NewV7().String(),
		TaskID:     taskID,
		MachineID:  file.MachineID,
		SourceName: file.SourceName,
		Name:       file.Name,
		Path:       file.SourcePath,
		Phase:      strata.ReclaimPhaseExcluded,
	}
	joined, stopJoin := s.cleanupContext(ctx)
	defer stopJoin()
	auditCtx, cancel := context.WithTimeout(joined, auditOperationTimeout)
	defer cancel()
	err := s.audit.CreateReclaim(auditCtx, record)
	if err == nil {
		err = s.finishReclaim(auditCtx, record, result)
	}
	if err != nil {
		log.Error("Persist excluded reclaim failure", "error", err, "task_id", taskID)
		s.observations.auditFailure()
	}
}
