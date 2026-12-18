package ingest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

// storeFile reserves, uploads and commits one file. The caller owns the prepared
// file and may reclaim it only after this method succeeds.
func (s *Service) storeFile(
	ctx context.Context,
	file *strata.PreparedArchive,
	metrics *fileUploadMetrics,
) (resultErr error) {
	start := time.Now()
	reservation, err := s.reserveFile(ctx, file)
	metrics.dedup = time.Since(start)
	if err != nil {
		return err
	}
	file.ObjectKey = reservation.Object.Key
	file.Compressed = reservation.Object.Compressed
	if reservation.State == strata.ArchiveCommitted {
		metrics.outcome = uploadSkipped
		return nil
	}
	committed := false
	workCtx, cancel := context.WithCancelCause(ctx)
	done := keepLease(workCtx, cancel, strata.ArchiveLeaseRenewInterval, func(renewCtx context.Context) error {
		err := s.repo.Renew(renewCtx, reservation.ID, reservation.LeaseToken)
		if err != nil {
			log.Warn("Archive lease renewal failed", "error", err, "archive_id", reservation.ID)
		}
		return err
	})
	defer func() {
		if cause := context.Cause(workCtx); cause != nil && resultErr != nil {
			resultErr = errors.Join(resultErr, cause)
		}
		cancel(nil)
		<-done
		if committed {
			return
		}
		releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), strata.ArchiveLeaseReleaseTimeout)
		defer stop()
		if err := s.repo.Release(releaseCtx, reservation.ID, reservation.LeaseToken); err != nil {
			log.Warn("Failed to release archive lease", "error", err)
		}
	}()
	if err := s.uploadReservedFile(workCtx, file, reservation, metrics); err != nil {
		return err
	}
	metrics.metadataAttempted = true
	start = time.Now()
	err = s.commitFile(workCtx, reservation)
	metrics.metadata = time.Since(start)
	if err != nil {
		return err
	}
	committed = true
	metrics.outcome = uploadSucceeded
	return nil
}

// reserveFile returns committed entries only after checking the persisted object key.
// Repairs use a compare-and-swap key so they cannot replace a concurrent repair.
func (s *Service) reserveFile(ctx context.Context, file *strata.PreparedArchive) (*strata.ArchiveReservation, error) {
	existing, err := s.repo.FindByIdentity(ctx, file.Entry.Identity())
	expectedKey := ""
	if err == nil && existing.State == strata.ArchiveCommitted {
		exists, err := s.storage.Exists(ctx, existing.Object.Key)
		if err != nil {
			return nil, err
		}
		if exists {
			return existing, nil
		}
		expectedKey = existing.Object.Key
	} else if err != nil && !errors.Is(err, strata.ErrNotFound) {
		return nil, err
	}
	candidate := file.Entry
	candidate.Object = strata.ArchivedObject{Key: file.ObjectKey, Compressed: file.Compressed}
	reservation, err := s.repo.Reserve(ctx, &candidate, expectedKey)
	if err != nil {
		return nil, err
	}
	if reservation.State == strata.ArchiveCommitted {
		exists, err := s.storage.Exists(ctx, reservation.Object.Key)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, fmt.Errorf("committed archive object missing: %s", reservation.Object.Key)
		}
	}
	return reservation, nil
}

func (s *Service) uploadReservedFile(
	ctx context.Context,
	file *strata.PreparedArchive,
	reservation *strata.ArchiveReservation,
	metrics *fileUploadMetrics,
) error {
	if reservation.State == strata.ArchiveUploaded {
		exists, err := s.storage.Exists(ctx, reservation.Object.Key)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
	}
	if s.config.UploadTimeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, s.config.UploadTimeout)
		defer stop()
	}
	metrics.uploadAttempted = true
	start := time.Now()
	object, err := s.pusher.Push(ctx, file)
	metrics.upload = time.Since(start)
	if err != nil {
		return err
	}
	metrics.uploadCompleted = true
	reservation.Object = object
	return nil
}

func (s *Service) commitFile(ctx context.Context, reservation *strata.ArchiveReservation) error {
	if err := s.repo.MarkUploaded(ctx, reservation); err != nil {
		return err
	}
	return s.repo.Commit(ctx, reservation.ID, reservation.LeaseToken)
}
