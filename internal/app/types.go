package app

import (
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/storage"
	"github.com/kochabx/strata/internal/strata"
)

// Use-case DTOs re-exported so commands depend on app, strata and output only.
type (
	PushCommand  = ingest.Command
	PreviewEntry = strata.PreviewEntry
	AuditStore   = ingest.AuditStore

	PullCommand    = restore.Command
	PullMode       = restore.Mode
	PullResult     = restore.Result
	PullFileResult = restore.FileResult

	ThawCommand = restore.ThawCommand
	ThawResult  = restore.ThawResult

	VerifyResult = storage.VerifyResult

	ReconcileOptions = storage.ReconcileOptions
	ReconcileEvent   = storage.ReconcileEvent
	ReconcileReport  = storage.ReconcileReport
)

const (
	PullModeLatest  = restore.ModeLatest
	PullModeMerge   = restore.ModeMerge
	PullFileSkipped = restore.FileSkipped

	DefaultMaxMatches = query.DefaultMaxMatches
	MaxMatchesLimit   = query.MaxMatchesLimit
)

func DefaultReconcileOptions() ReconcileOptions { return storage.DefaultReconcileOptions() }
