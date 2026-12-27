package ingest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type benchmarkObjectStore struct{ noopObjectStore }

func (benchmarkObjectStore) Put(_ context.Context, _ string, source io.Reader, _ strata.ObjectMetadata) error {
	_, err := io.Copy(io.Discard, source)
	return err
}

// Measures real scanning, fingerprinting, processing and compression with
// repository calls stubbed and upload bytes fully drained. It excludes remote
// PostgreSQL/S3 latency and intentionally provides a reproducible local baseline.
func BenchmarkArchivePipeline(b *testing.B) {
	previous := log.Default()
	log.SetDefault(log.New(log.WithWriter(io.Discard)))
	b.Cleanup(func() { log.SetDefault(previous) })
	for _, size := range []struct {
		name         string
		files, bytes int
	}{{"small-logs", 64, 8 << 10}, {"large-logs", 8, 1 << 20}} {
		for _, compressed := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/compressed=%t", size.name, compressed), func(b *testing.B) {
				dir := b.TempDir()
				line := []byte("2026-11-16T12:00:00Z level=INFO request=123456 method=GET path=/api/items status=200 duration_ms=42\n")
				data := bytes.Repeat(line, size.bytes/len(line)+1)[:size.bytes]
				for i := 0; i < size.files; i++ {
					if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("log-%03d.log", i)), data, 0600); err != nil {
						b.Fatal(err)
					}
				}
				locker := fs.NewFileLocker()
				store := benchmarkObjectStore{}
				service, err := NewService(Config{Sources: []strata.SourceConfig{{Name: "logs", Path: dir, Policy: strata.SourcePolicy{Compressed: compressed}}}}, noopFileRepository{}, store, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), NewPusher(store, nil, nil))
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(service.Close)
				b.SetBytes(int64(size.files * size.bytes))
				b.ReportAllocs()
				for b.Loop() {
					result, err := service.Run(b.Context(), &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy(), SourceName: "logs"})
					if err != nil {
						b.Fatal(err)
					}
					if result.Stats.Pushed != int64(size.files) {
						b.Fatalf("uploaded %d files, want %d", result.Stats.Pushed, size.files)
					}
				}
			})
		}
	}
}

func BenchmarkDiskPressureArchive(b *testing.B) {
	previous := log.Default()
	log.SetDefault(log.New(log.WithWriter(io.Discard)))
	b.Cleanup(func() { log.SetDefault(previous) })
	dir := b.TempDir()
	const files = 64
	const fileBytes = 8 << 10
	for i := range files {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("disk-%03d.log", i)), bytes.Repeat([]byte("x"), fileBytes), 0600); err != nil {
			b.Fatal(err)
		}
	}
	locker := fs.NewFileLocker()
	store := benchmarkObjectStore{}
	service, err := NewService(Config{Sources: []strata.SourceConfig{{Name: "logs", Path: dir}}}, noopFileRepository{}, store,
		fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), NewPusher(store, nil, nil),
		WithDiskUsage(func(string) (*strata.DiskUsage, error) {
			return &strata.DiskUsage{UsedPercent: 90, Available: 100 << 20}, nil
		}))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(service.Close)
	b.SetBytes(files * fileBytes)
	b.ReportAllocs()
	for b.Loop() {
		result, err := service.Run(b.Context(), &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "logs", DiskLowWatermark: 70})
		if err != nil || result.Stats.Pushed != files {
			b.Fatalf("archive result=%+v err=%v", result, err)
		}
	}
	b.ReportMetric(float64(service.DiskChecks())/float64(b.N), "disk-checks/op")
}
