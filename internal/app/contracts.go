package app

import (
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/storage"
	"github.com/kochabx/strata/internal/storage/postgres"
)

// Interface implementation assertions.
var (
	_ ingest.ArchiveWriter           = (*postgres.Repository)(nil)
	_ restore.ArchiveRestoreReader   = (*postgres.Repository)(nil)
	_ storage.ArchiveHistoryReader   = (*postgres.Repository)(nil)
	_ storage.ArchiveInventoryReader = (*postgres.Repository)(nil)
	_ query.ArchiveReader            = (*postgres.Repository)(nil)
)
