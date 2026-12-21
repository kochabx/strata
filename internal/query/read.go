package query

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// ReadRequest selects one file by archive ID, or by machine, source and name.
// Without a location, the live local file is preferred and the latest archive
// is the fallback.
type ReadRequest struct {
	ArchiveID int64
	Location  strata.Location
	MachineID string
	Source    string
	Name      string
	From      int64
	Count     int
	Tail      int
	Raw       bool
}

func (r *Router) openArchived(ctx context.Context, f strata.FileInfo) (*content.Reader, error) {
	if r.deps.Objects == nil {
		return nil, errors.New("object storage is not configured")
	}
	if f.Compressed && !f.Seekable {
		if objects, ok := r.deps.Objects.(ObjectStreamReader); ok {
			return content.OpenStream(func() (io.ReadCloser, error) { return objects.Open(ctx, f.ObjectKey) }), nil
		}
	}
	ra := r.deps.Objects.ReaderAt(ctx, f.ObjectKey, f.ObjectSize)
	if f.Seekable || !f.Compressed {
		ra = r.cache.ReaderAtContext(ctx, f.ObjectKey, ra, f.ObjectSize)
	}
	return content.OpenReaderAt(ra, f.ObjectSize, f.Compressed)
}

// Read returns a line range or the tail of one file.
func (r *Router) Read(ctx context.Context, req ReadRequest) (strata.ReadResult, error) {
	if r.cfg.Mode == strata.ModeOnline && (req.ArchiveID != 0 || req.Location == strata.LocationArchived) {
		return strata.ReadResult{}, errArchivesDisabled
	}
	if !r.OnlineEnabled() && req.Location == strata.LocationLocal {
		return strata.ReadResult{}, errOnlineDisabled
	}
	if req.From < 0 || req.Count < 0 || req.Tail < 0 {
		return strata.ReadResult{}, fmt.Errorf("%w: from, count and tail must not be negative", strata.ErrInvalidInput)
	}
	if req.Tail > 0 && (req.From != 0 || req.Count != 0) {
		return strata.ReadResult{}, fmt.Errorf("%w: tail cannot be combined with from or count", strata.ErrInvalidInput)
	}
	if req.Count > MaxReadLines || req.Tail > MaxReadLines {
		return strata.ReadResult{}, fmt.Errorf("%w: count and tail must not exceed %d", strata.ErrInvalidInput, MaxReadLines)
	}
	if req.ArchiveID > 0 && req.Location == strata.LocationLocal {
		return strata.ReadResult{}, fmt.Errorf("%w: archive_id cannot be combined with location=local", strata.ErrInvalidInput)
	}
	principal := strata.PrincipalFrom(ctx)
	if req.ArchiveID > 0 {
		f, err := r.archives().FindByID(ctx, req.ArchiveID)
		if err != nil {
			return strata.ReadResult{}, err
		}
		file := FileInfoOf(f)
		if principal.CheckSource(file.Source) != nil {
			return strata.ReadResult{}, fmt.Errorf("%w: archive %d", strata.ErrNotFound, req.ArchiveID)
		}
		if req.Source != "" && req.Source != file.Source {
			return strata.ReadResult{}, fmt.Errorf("%w: archive ID %d in source %q", strata.ErrNotFound, req.ArchiveID, req.Source)
		}
		return r.readArchived(ctx, file, req)
	}
	if req.Source == "" || req.Name == "" {
		return strata.ReadResult{}, fmt.Errorf("%w: supply an archive ID, or source and name", strata.ErrInvalidInput)
	}
	if err := principal.CheckSource(req.Source); err != nil {
		return strata.ReadResult{}, err
	}
	if req.Location != strata.LocationArchived && r.deps.Nodes != nil {
		result, err := r.readLocal(ctx, req)
		if err == nil || req.Location == strata.LocationLocal || !errors.Is(err, strata.ErrNotFound) {
			return result, err
		}
	} else if req.Location == strata.LocationLocal {
		return strata.ReadResult{}, fmt.Errorf("%w: local files are not available in this mode", strata.ErrInvalidInput)
	}
	latest := strata.Filter{MachineID: req.MachineID, SourceName: req.Source, Name: req.Name}
	page, err := r.archives().Query(ctx, latest, strata.PageRequest{Limit: 1})
	if err != nil {
		return strata.ReadResult{}, err
	}
	if len(page.Files) == 0 {
		return strata.ReadResult{}, fmt.Errorf("%w: %s/%s", strata.ErrNotFound, req.Source, req.Name)
	}
	return r.readArchived(ctx, FileInfoOf(page.Files[0]), req)
}

func (r *Router) readLocal(ctx context.Context, req ReadRequest) (strata.ReadResult, error) {
	if nodes, ok := r.deps.Nodes.(SnapshotContext); ok {
		ctx = nodes.WithNodeSnapshot(ctx)
	}
	machine := req.MachineID
	if machine == "" {
		nodes, err := r.deps.Nodes.Nodes(ctx)
		if err != nil {
			return strata.ReadResult{}, err
		}
		nodes = slices.DeleteFunc(nodes, func(n strata.NodeLease) bool { return !n.Serves(req.Source) })
		switch len(nodes) {
		case 0:
			return strata.ReadResult{}, fmt.Errorf("%w: no live agent serves source %q", strata.ErrNotFound, req.Source)
		case 1:
			machine = nodes[0].MachineID
		default:
			return strata.ReadResult{}, fmt.Errorf("%w: several agents serve source %q; supply machine_id", strata.ErrInvalidInput, req.Source)
		}
	}
	result, err := r.deps.Nodes.Read(ctx, machine, strata.LocalReadRequest{
		Source: req.Source, Name: req.Name, From: req.From, Count: req.Count, Tail: req.Tail,
		Redact: r.redactor(req.Raw).Rules(),
	})
	result.File.MachineID = cmp.Or(result.File.MachineID, machine)
	return result, err
}

func (r *Router) readArchived(ctx context.Context, f strata.FileInfo, req ReadRequest) (strata.ReadResult, error) {
	reader, err := r.openArchived(ctx, f)
	if err != nil {
		return strata.ReadResult{}, err
	}
	lines, err := readLines(ctx, reader, req.From, req.Count, req.Tail)
	if err != nil {
		return strata.ReadResult{}, err
	}
	redactLines(r.redactor(req.Raw), f.Source, lines)
	return strata.ReadResult{File: f, Lines: lines}, nil
}
