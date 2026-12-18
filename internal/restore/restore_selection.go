package restore

import (
	"context"

	"github.com/kochabx/strata/internal/strata"
)

// Version selection is implemented by the repository, before rows reach the pipeline.
func (s *Service) walkEntries(
	ctx context.Context,
	criteria strata.Filter,
	mode Mode,
	visit func(*strata.File) error,
) error {
	return walkRestoreEntries(ctx, s.repo, criteria, mode, visit)
}

func walkRestoreEntries(
	ctx context.Context,
	repo ArchiveRestoreReader,
	criteria strata.Filter,
	mode Mode,
	visit func(*strata.File) error,
) error {
	if mode == ModeLatest {
		return repo.WalkLatest(ctx, criteria, visit)
	}
	return repo.Walk(ctx, criteria, visit)
}
