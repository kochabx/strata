package ingest

import (
	"context"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Discover resolves the complete request before starting I/O producers.
// The producer owns every lock until a file is handed to the consumer.
func (p *Planner) Discover(ctx context.Context, req *Command) (strata.FileStream, error) {
	scans, err := p.resolveScans(req)
	if err != nil {
		return strata.FileStream{}, err
	}
	files := make(chan *strata.LockedFile, max(p.config.Buffer, 1))
	done := make(chan error, 1)
	go func() {
		defer close(files)
		for _, scan := range scans {
			if err := p.discoverScan(ctx, scan, req.Mode, files); err != nil {
				done <- err
				return
			}
		}
		done <- context.Cause(ctx)
	}()
	return strata.NewFileStream(files, func() error { return <-done }), nil
}

func (p *Planner) discoverScan(
	ctx context.Context,
	scan sourceScan,
	mode strata.ArchiveMode,
	out chan<- *strata.LockedFile,
) error {
	stream := p.scanner.Discover(ctx, p.sourceFilter(scan.source, scan.path, mode))
	if mode != strata.ArchiveModeDiskPressure {
		return forwardDiscovered(ctx, stream, out)
	}
	candidates, err := p.diskCandidates(stream)
	if err != nil {
		return err
	}
	for i, file := range candidates {
		if !sendFile(ctx, out, file) {
			releaseLockedFiles(candidates[i:])
			return context.Cause(ctx)
		}
	}
	return context.Cause(ctx)
}

func forwardDiscovered(ctx context.Context, stream strata.FileStream, out chan<- *strata.LockedFile) error {
	for file := range stream.Files {
		if !sendFile(ctx, out, file) {
			file.Release()
			drainFileStream(stream)
			return context.Cause(ctx)
		}
	}
	if err := stream.Wait(); err != nil {
		return err
	}
	return context.Cause(ctx)
}

const maxDiskPressureCandidates = 4096

func (p *Planner) diskCandidates(stream strata.FileStream) ([]*strata.LockedFile, error) {
	var candidates []*strata.LockedFile
	now := time.Now()
	for file := range stream.Files {
		plan, err := p.Plan(file.File)
		if err != nil {
			file.Release()
			continue
		}
		reclaimExcluded := !plan.Upload && plan.ExcludedRetention > 0 &&
			!time.Unix(file.File.Metadata.ModifyTime, 0).After(now.Add(-plan.ExcludedRetention))
		if !plan.Upload && !reclaimExcluded {
			file.Release()
			continue
		}
		candidates = keepLRUFile(candidates, file, maxDiskPressureCandidates)
	}
	if err := stream.Wait(); err != nil {
		releaseLockedFiles(candidates)
		return nil, err
	}
	sortLRUFiles(candidates)
	return candidates, nil
}
