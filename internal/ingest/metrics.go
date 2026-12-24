package ingest

import (
	"context"
	"log/slog"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

type uploadOutcome string

const (
	uploadSucceeded uploadOutcome = "uploaded"
	uploadSkipped   uploadOutcome = "skipped"
	uploadFailed    uploadOutcome = "failed"
	uploadCanceled  uploadOutcome = "canceled"
)

// fileUploadMetrics measures worker execution, excluding scanning, fingerprinting
// and queue waits. Compression and upload overlap and share one wall-clock stage.
type fileUploadMetrics struct {
	reclaim           *strata.ReclaimResult
	started           time.Time
	dedup             time.Duration
	upload            time.Duration
	metadata          time.Duration
	outcome           uploadOutcome
	failure           error
	uploadAttempted   bool
	uploadCompleted   bool
	metadataAttempted bool
}

func (m *fileUploadMetrics) log(taskID string, file *strata.PreparedArchive) {
	level := slog.LevelInfo
	switch {
	case m.outcome == uploadFailed || m.reclaim != nil && m.reclaim.Outcome == strata.ReclaimFailed:
		level = slog.LevelWarn
	case m.outcome == uploadSkipped:
		level = slog.LevelDebug
	}
	logger := log.Default().Slog()
	if !logger.Enabled(context.Background(), level) {
		return
	}
	bytes := file.UploadStats
	attrs := []any{
		"task_id", taskID,
		"source", file.OriginalFile.SourceName,
		"display_group", file.OriginalFile.DisplayGroup,
		"file", file.OriginalFile.SourcePath,
		"object_key", file.ObjectKey,
		"outcome", m.outcome,
		"compressed", file.Compressed,
		"dedup_ms", float64(m.dedup) / float64(time.Millisecond),
		"compress_upload_ms", float64(m.upload) / float64(time.Millisecond),
		"metadata_ms", float64(m.metadata) / float64(time.Millisecond),
		"total_ms", float64(time.Since(m.started)) / float64(time.Millisecond),
		"upload_attempted", m.uploadAttempted,
		"upload_completed", m.uploadCompleted,
		"metadata_attempted", m.metadataAttempted,
		"source_bytes", file.OriginalFile.Metadata.Size,
		"read_bytes", bytes.ReadBytes,
		"upload_bytes", bytes.UploadBytes,
		"read_bytes_per_second", bytesPerSecond(bytes.ReadBytes, m.upload),
		"upload_bytes_per_second", bytesPerSecond(bytes.UploadBytes, m.upload),
	}
	if m.reclaim == nil {
		attrs = append(attrs, "reclaim_outcome", "not-attempted")
	} else {
		attrs = append(attrs, "reclaim_outcome", string(m.reclaim.Outcome), "reclaim_reason", string(m.reclaim.Reason))
		if m.reclaim.Err != nil {
			attrs = append(attrs, "reclaim_error", m.reclaim.Err.Error())
		}
	}
	if file.Compressed {
		compressionLevel := strata.DefaultCompressionLevel
		if file.CompressionLevel != nil {
			compressionLevel = *file.CompressionLevel
		}
		attrs = append(attrs, "zstd_level", compressionLevel)
	}
	if m.uploadCompleted && file.OriginalFile.Metadata.Size > 0 {
		attrs = append(attrs, "compression_ratio", float64(bytes.UploadBytes)/float64(file.OriginalFile.Metadata.Size))
	}
	if m.failure != nil {
		attrs = append(attrs, "error", m.failure)
	}
	logger.Log(context.Background(), level, "Archive file transfer statistics", attrs...)
}

func bytesPerSecond(size int64, elapsed time.Duration) float64 {
	if size <= 0 || elapsed <= 0 {
		return 0
	}
	return float64(size) / elapsed.Seconds()
}
