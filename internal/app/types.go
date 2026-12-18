package app

import (
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/restore"
)

// Use-case DTOs re-exported so commands depend on app, strata and output only.
type (
	PushCommand  = ingest.Command
	PreviewEntry = ingest.PreviewEntry
	AuditStore   = ingest.AuditStore

	PullCommand    = restore.Command
	PullMode       = restore.Mode
	PullResult     = restore.Result
	PullFileResult = restore.FileResult

	ThawCommand = restore.ThawCommand
	ThawResult  = restore.ThawResult

	VerifyResult = restore.VerifyResult

	ReconcileOptions = restore.ReconcileOptions
	ReconcileEvent   = restore.ReconcileEvent
	ReconcileReport  = restore.ReconcileReport
)

const (
	PullModeLatest  = restore.ModeLatest
	PullModeMerge   = restore.ModeMerge
	PullFileSkipped = restore.FileSkipped
)

func DefaultReconcileOptions() ReconcileOptions { return restore.DefaultReconcileOptions() }
