package app

import (
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/storage/postgres"
)

// 接口实现断言
var (
	_ ingest.ArchiveWriter         = (*postgres.Repository)(nil)
	_ restore.ArchiveRestoreReader = (*postgres.Repository)(nil)
	_ query.ArchiveReader          = (*postgres.Repository)(nil)
)
