package query

import (
	"cmp"
	"container/heap"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// LiveFile is an open local file with a size snapshot taken at open; reads
// never go past that size, so a growing file reads consistently.
type LiveFile interface {
	io.ReaderAt
	Size() int64
	Close() error
}

// LiveStore reads live source trees inside their sandbox.
type LiveStore interface {
	List(ctx context.Context, req strata.NodeFilesRequest) iter.Seq2[strata.FileInfo, error]
	Open(ctx context.Context, source, name string) (LiveFile, error)
	Sources() []string
}

type sourceTimeProvider interface {
	SourceTimes() map[string]strata.TimeConfig
}

// NodeReader defaults bound one live scan slice when the caller sends none.
const (
	defaultScanBytes   = 256 << 20
	defaultScanTimeout = 30 * time.Second
	maxLiveFiles      = 10000
	MaxReadLines       = 1000

	defaultSearchConcurrency = 4
)

// NodeReader executes live reads on this machine. Agents serve it over the internal
// RPC; standalone mode calls it in process.
type NodeReader struct {
	machineID string
	store     LiveStore

	mu        sync.Mutex
	redactors map[uint64]cachedRedactor
	regex     []cachedNodeQuery
}

// maxCachedRedactors bounds distinct rule sets kept compiled; the server
// normally sends the same rules with every request.
const maxCachedRedactors = 16

func NewNodeReader(machineID string, store LiveStore) *NodeReader {
	return &NodeReader{machineID: machineID, store: store, redactors: make(map[uint64]cachedRedactor)}
}

type cachedRedactor struct {
	rules    []strata.RedactRule
	compiled *content.Redactor
}

type cachedNodeQuery struct {
	regex string
	query *content.Query
}

func ruleHash(rules []strata.RedactRule) uint64 {
	h := xxhash.New()
	var buffer [8]byte
	number := func(n int) { binary.LittleEndian.PutUint64(buffer[:], uint64(n)); _, _ = h.Write(buffer[:]) }
	str := func(s string) { number(len(s)); _, _ = h.WriteString(s) }
	for _, r := range rules {
		str(r.Name)
		str(r.Pattern)
		str(r.Replacement)
		number(r.KeepPrefix)
		number(r.KeepSuffix)
		if r.Searchable {
			number(1)
		} else {
			number(0)
		}
		number(len(r.Sources))
		for _, source := range r.Sources {
			str(source)
		}
	}
	return h.Sum64()
}

func equalRule(a, b strata.RedactRule) bool {
	return a.Name == b.Name && a.Pattern == b.Pattern && a.Replacement == b.Replacement &&
		a.KeepPrefix == b.KeepPrefix && a.KeepSuffix == b.KeepSuffix && a.Searchable == b.Searchable &&
		slices.Equal(a.Sources, b.Sources)
}

// redactor returns the compiled rules, compiling each distinct set once.
func (l *NodeReader) redactor(rules []strata.RedactRule) (*content.Redactor, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	key := ruleHash(rules)
	l.mu.Lock()
	cached, ok := l.redactors[key]
	l.mu.Unlock()
	if ok && slices.EqualFunc(cached.rules, rules, equalRule) {
		return cached.compiled, nil
	}
	redactor, err := content.NewRedactor(nil, rules)
	if err != nil {
		return nil, err
	}
	copied := slices.Clone(rules)
	for i := range copied {
		copied[i].Sources = slices.Clone(copied[i].Sources)
	}
	l.mu.Lock()
	if len(l.redactors) >= maxCachedRedactors {
		clear(l.redactors)
	}
	l.redactors[key] = cachedRedactor{rules: copied, compiled: redactor}
	l.mu.Unlock()
	return redactor, nil
}

func (l *NodeReader) matcher(m content.Matcher) (*content.Query, error) {
	if m.Regex == "" || m.Text != "" {
		return m.Compile()
	}
	l.mu.Lock()
	for i, cached := range l.regex {
		if cached.regex == m.Regex {
			copy(l.regex[1:i+1], l.regex[:i])
			l.regex[0] = cached
			l.mu.Unlock()
			return cached.query, nil
		}
	}
	l.mu.Unlock()

	query, err := m.Compile()
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	for i, cached := range l.regex {
		if cached.regex == m.Regex {
			copy(l.regex[1:i+1], l.regex[:i])
			l.regex[0] = cached
			return cached.query, nil
		}
	}
	const limit = 32
	if len(l.regex) < limit {
		l.regex = append(l.regex, cachedNodeQuery{})
	}
	copy(l.regex[1:], l.regex)
	l.regex[0] = cachedNodeQuery{regex: m.Regex, query: query}
	return query, nil
}

// Files lists live files sorted by source and name.
func (l *NodeReader) Files(ctx context.Context, req strata.NodeFilesRequest) (strata.LiveFileListing, error) {
	files := []strata.FileInfo{}
	var page liveFileHeap
	var incomplete error
	for file, err := range l.store.List(ctx, req) {
		if err != nil {
			if ctx.Err() != nil {
				return strata.LiveFileListing{}, ctx.Err()
			}
			incomplete = fmt.Errorf("%w: one or more paths could not be listed", strata.ErrIncompleteFileList)
			continue
		}
		if req.Name != "" && file.Name != req.Name || req.Contains != "" && !strings.Contains(file.Name, req.Contains) {
			continue
		}
		if req.Limit == 0 && len(files) == maxLiveFiles {
			incomplete = fmt.Errorf("%w: file limit reached", strata.ErrIncompleteFileList)
			break
		}
		file.MachineID, file.Location = l.machineID, strata.LocationLive
		if strata.LiveFileCursor(file.Source, file.Name) <= req.After {
			continue
		}
		if req.Limit <= 0 || len(files) < req.Limit {
			files = append(files, file)
			continue
		}
		// Indexed listings already yield at most one page. Initialize a heap
		// only when a streaming fallback actually exceeds the page size.
		if page == nil {
			page = liveFileHeap(files)
			heap.Init(&page)
		}
		page.keep(file)
	}
	if !slices.IsSortedFunc(files, compareLiveFiles) {
		slices.SortFunc(files, compareLiveFiles)
	}
	if req.IncludeFingerprint {
		if store, ok := l.store.(FingerprintProvider); ok {
			if len(files) == 1 {
				files[0].Fingerprint = store.SnapshotFingerprint(ctx, files[0])
			} else if len(files) > 1 {
				workers := min(8, len(files))
				var wg sync.WaitGroup
				var next atomic.Int64
				for range workers {
					wg.Go(func() {
						for ctx.Err() == nil {
							i := int(next.Add(1) - 1)
							if i >= len(files) {
								return
							}
							files[i].Fingerprint = store.SnapshotFingerprint(ctx, files[i])
						}
					})
				}
				wg.Wait()
			}
		}
	}
	return strata.LiveFileListing{Files: files}, incomplete
}

type leasedOpener interface {
	OpenLeased(ctx context.Context, source, name, identity string) (LiveFile, error)
}

type leasedFile interface {
	Retain(identity string)
	Release(identity string)
}

// Scan scans one bounded slice of a live file starting at req.Start.
func (l *NodeReader) Scan(ctx context.Context, req strata.NodeScanRequest) (strata.ScanResult, error) {
	query, err := l.matcher(content.Matcher{Text: req.Text, Regex: req.Regex})
	if err != nil {
		return strata.ScanResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	redactor, err := l.redactor(req.Redact)
	if err != nil {
		return strata.ScanResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	file, reader, err := l.openContent(ctx, req.Source, req.Name, req.FileIdentity)
	if err != nil {
		return strata.ScanResult{}, err
	}
	defer file.Close()
	var identity string
	if identified, ok := file.(interface{ FileIdentity(string) (string, error) }); ok {
		identity, err = identified.FileIdentity(req.FileIdentity)
		if err != nil {
			return strata.ScanResult{}, err
		}
	}
	leasable, isLeasable := file.(leasedFile)
	if req.FileIdentity != "" && identity != req.FileIdentity {
		if isLeasable {
			leasable.Release(req.FileIdentity)
		}
		return strata.ScanResult{}, strata.ErrOnlineFileChanged
	}
	if req.Start.Offset > file.Size() {
		if isLeasable && req.FileIdentity != "" {
			leasable.Release(req.FileIdentity)
		}
		return strata.ScanResult{}, fmt.Errorf("online file shrank since the search started")
	}
	scan, err := reader.ScanFrom(ctx, req.Start, content.ScanOptions{
		Query:      query,
		Source:     req.Source,
		Redactor:   redactor,
		Before:     req.Before,
		After:      req.After,
		MaxMatches: req.MaxMatches,
		MaxBytes:   cmp.Or(req.MaxBytes, defaultScanBytes),
		Deadline:   time.Now().Add(cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, defaultScanTimeout)),
		Fields:     req.Fields,
	})
	if err == nil && isLeasable && identity != "" {
		if scan.More || scan.Next != nil || len(scan.Hits) > 0 {
			leasable.Retain(identity)
		} else if req.FileIdentity != "" {
			leasable.Release(identity)
		}
	}
	scan.FileIdentity = identity
	return scan, err
}

// Read returns a line range or the tail of a live file.
func (l *NodeReader) Read(ctx context.Context, req strata.NodeReadRequest) (strata.ReadResult, error) {
	redactor, err := l.redactor(req.Redact)
	if err != nil {
		return strata.ReadResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	file, reader, err := l.openContent(ctx, req.Source, req.Name, "")
	if err != nil {
		return strata.ReadResult{}, err
	}
	defer file.Close()
	lines, err := readLines(ctx, reader, req.From, req.Count, req.Tail)
	if err != nil {
		return strata.ReadResult{}, err
	}
	redactLines(redactor, req.Source, lines)
	return strata.ReadResult{
		File: strata.FileInfo{
			Location:  strata.LocationLive,
			MachineID: l.machineID,
			Source:    req.Source,
			Name:      req.Name,
			Size:      file.Size(),
		},
		Lines: lines,
	}, nil
}

func (l *NodeReader) openContent(ctx context.Context, source, name, identity string) (LiveFile, *content.Reader, error) {
	var file LiveFile
	var err error
	if opener, ok := l.store.(leasedOpener); ok && identity != "" {
		file, err = opener.OpenLeased(ctx, source, name, identity)
	} else {
		file, err = l.store.Open(ctx, source, name)
	}
	if err != nil {
		return nil, nil, err
	}
	reader, err := content.OpenReaderAt(file, file.Size(), false)
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	return file, reader, nil
}

func readLines(ctx context.Context, reader *content.Reader, from int64, count, tail int) ([]strata.TextLine, error) {
	if tail > 0 {
		return reader.Tail(ctx, min(tail, MaxReadLines))
	}
	if count <= 0 {
		count = 100
	}
	return reader.ReadLines(ctx, from, min(count, MaxReadLines))
}

// redactLines applies both stages: a read returns text for display only.
func redactLines(redactor *content.Redactor, source string, lines []strata.TextLine) {
	for i := range lines {
		lines[i].Text = redactor.Output(source, lines[i].Text)
	}
}

// DirectNodes routes live reads to this process (standalone mode): the same
// contract as the cluster client, with no network hop.
type DirectNodes struct {
	reader *NodeReader
	lease  strata.NodeLease
}

func NewDirectNodes(reader *NodeReader) *DirectNodes {
	return &DirectNodes{reader: reader, lease: strata.NodeLease{MachineID: reader.machineID, Sources: reader.store.Sources()}}
}

func (n *DirectNodes) Nodes(context.Context) ([]strata.NodeLease, error) {
	return []strata.NodeLease{n.lease}, nil
}

func (n *DirectNodes) check(machineID, source string) error {
	if machineID != "" && machineID != n.lease.MachineID {
		return fmt.Errorf("%w: no live agent for machine %q", strata.ErrNotFound, machineID)
	}
	if !n.lease.Serves(source) {
		return fmt.Errorf("%w: unknown live source %q", strata.ErrNotFound, source)
	}
	return nil
}

func (n *DirectNodes) Files(
	ctx context.Context,
	machineID string,
	req strata.NodeFilesRequest,
) (strata.NodeFileListing, error) {
	if n.check(machineID, req.Source) != nil {
		return strata.NodeFileListing{}, nil
	}
	if n.lease.MachineID < req.AfterMachine {
		return strata.NodeFileListing{}, nil
	}
	if n.lease.MachineID != req.AfterMachine {
		req.After = ""
	}
	if req.Limit == 0 {
		req.Limit = -1 // Standalone queries have no RPC response limit.
	}
	page, err := n.reader.Files(ctx, req)
	result := strata.NodeFileListing{Files: page.Files}
	if errors.Is(err, strata.ErrIncompleteFileList) {
		result.Warnings = []strata.NodeWarning{{MachineID: n.lease.MachineID, Error: err.Error(), IncompleteFileList: true}}
		return result, nil
	}
	return result, err
}

func (n *DirectNodes) Scan(ctx context.Context, machineID string, req strata.NodeScanRequest) (strata.ScanResult, error) {
	if err := n.check(machineID, req.Source); err != nil {
		return strata.ScanResult{}, err
	}
	return n.reader.Scan(ctx, req)
}

func (n *DirectNodes) Read(ctx context.Context, machineID string, req strata.NodeReadRequest) (strata.ReadResult, error) {
	if err := n.check(machineID, req.Source); err != nil {
		return strata.ReadResult{}, err
	}
	return n.reader.Read(ctx, req)
}

func (n *DirectNodes) Aggregate(ctx context.Context, machineID string, req strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	if req.ResumeMachine != "" && (req.ResumeMachine != n.reader.machineID || n.check(machineID, req.Source) != nil) {
		return strata.NodeAggregateResult{}, strata.ErrNotFound
	}
	if n.check(machineID, req.Source) != nil {
		return strata.NodeAggregateResult{}, nil
	}
	out, err := n.reader.Aggregate(ctx, req)
	if out.Next != "" {
		out.NextMachine = n.reader.machineID
	}
	return out, err
}

func (n *DirectNodes) Search(ctx context.Context, machineID string, req strata.NodeSearchRequest) (strata.NodeSearchResult, error) {
	if req.ResumeMachine != "" && (req.ResumeMachine != n.reader.machineID || n.check(machineID, req.Source) != nil) {
		return strata.NodeSearchResult{}, strata.ErrNotFound
	}
	if n.check(machineID, req.Source) != nil {
		return strata.NodeSearchResult{}, nil
	}
	out, err := n.reader.Search(ctx, req)
	if out.Next != "" {
		out.NextMachine = n.reader.machineID
	}
	return out, err
}

// Aggregate executes a node-level Map+Combine aggregation across live files.
func (l *NodeReader) Aggregate(ctx context.Context, req strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	var q *content.Query
	if req.Text != "" || req.Regex != "" {
		var err error
		q, err = l.matcher(content.Matcher{Text: req.Text, Regex: req.Regex})
		if err != nil {
			return strata.NodeAggregateResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
		}
	}
	redactor, err := l.redactor(req.Redact)
	if err != nil {
		return strata.NodeAggregateResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	var sourceTime map[string]strata.TimeConfig
	if stp, ok := l.store.(sourceTimeProvider); ok {
		sourceTime = stp.SourceTimes()
	}
	if strings.TrimSpace(req.Spec.TimeBucket) != "" && strings.TrimSpace(req.Spec.TimeField) == "" && req.Source != "" {
		if sourceTime[req.Source].Field == "" {
			return strata.NodeAggregateResult{}, fmt.Errorf("%w: time_bucket requires time_field (specify time_field or configure time.field on source %q)", strata.ErrInvalidInput, req.Source)
		}
	}
	extractor, err := content.CompileExtractorWithSources(req.Spec, sourceTime)
	if err != nil {
		return strata.NodeAggregateResult{}, err
	}

	next, err := decodeCursor(req.After)
	if err != nil || (next.Phase != "" && next.Phase != strata.LocationLive) {
		return strata.NodeAggregateResult{}, fmt.Errorf("%w: invalid agent aggregation cursor", strata.ErrInvalidInput)
	}
	after := next.After
	if next.File != "" {
		after = next.File
	}
	listing, listErr := l.Files(ctx, strata.NodeFilesRequest{
		Source:             req.Source,
		Name:               req.Name,
		Contains:           req.Contains,
		TimeRange:          req.TimeRange,
		After:              after,
		IncludeFingerprint: req.IncludeFingerprints,
		Limit:              -1,
	})
	var warnings []strata.NodeWarning
	if errors.Is(listErr, strata.ErrIncompleteFileList) {
		warnings = append(warnings, strata.NodeWarning{MachineID: l.machineID, Error: listErr.Error(), IncompleteFileList: true})
	} else if listErr != nil {
		return strata.NodeAggregateResult{}, listErr
	}

	deadline := time.Now().Add(cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, defaultScanTimeout))
	if soft := softDeadlineOf(ctx); !soft.IsZero() && soft.Before(deadline) {
		deadline = soft
	}

	agg := content.NewAggregator(extractor.Keys(), req.Spec.MaxGroups, req.Spec.IncludeSample)
	files := listing.Files
	if next.File != "" {
		source, name, ok := strata.CutFileCursor(next.File)
		if !ok || source == "" || name == "" || (req.Source != "" && req.Source != source) ||
			(req.Name != "" && req.Name != name) || !strings.Contains(name, req.Contains) {
			return strata.NodeAggregateResult{}, fmt.Errorf("%w: invalid agent aggregation file", strata.ErrInvalidInput)
		}
		files = append([]strata.FileInfo{{Source: source, Name: name}}, files...)
	}
	type fileOut struct {
		scan strata.ScanResult
		err  error
	}
	results := make([]fileOut, len(files))
	workers := min(max(runtime.GOMAXPROCS(0), 2), 8, len(files))
	var wg sync.WaitGroup
	var index atomic.Int64
	for range workers {
		wg.Go(func() {
			for ctx.Err() == nil && !aggregateDeadlineReached(deadline) {
				i := int(index.Add(1) - 1)
				if i >= len(files) {
					return
				}
				f := files[i]
				var pos strata.ScanPosition
				var identity string
				if i == 0 && next.File != "" {
					pos, identity = next.Pos, next.FileIdentity
				}
				scan, err := l.scanAggregateFile(ctx, f, pos, identity, content.ScanOptions{
					Query: q, Source: f.Source, Redactor: redactor,
					MaxBytes: cmp.Or(req.MaxBytes, defaultScanBytes), Deadline: deadline,
					Aggregate:     extractor,
					AggregateMeta: content.ExtractMeta{Source: f.Source, Machine: l.machineID, File: f.Name},
					MaxGroups:     req.Spec.MaxGroups, IncludeSample: req.Spec.IncludeSample,
				})
				results[i] = fileOut{scan: scan, err: err}
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return strata.NodeAggregateResult{}, err
	}

	out := strata.NodeAggregateResult{Warnings: warnings}
	resume := next
	resume.Phase = strata.LocationLive
	for i, f := range files {
		res := results[i]
		if (res.scan.Aggregate == nil && res.scan.Next == nil && res.err == nil) || errors.Is(res.err, context.DeadlineExceeded) {
			out.Next = resume.encode()
			break
		}
		if i == 0 && next.File != "" && res.err != nil {
			return strata.NodeAggregateResult{}, fmt.Errorf("resume aggregation for %q: %w", f.Name, res.err)
		}
		if res.err != nil && !errors.Is(res.err, content.ErrBinary) && !errors.Is(res.err, os.ErrNotExist) {
			out.Warnings = append(out.Warnings, strata.NodeWarning{
				MachineID: l.machineID, Error: fmt.Sprintf("%s: %v", f.Name, res.err),
			})
		}
		key := strata.LiveFileCursor(f.Source, f.Name)
		rotation := liveRotationKey(strata.LiveFileCursor(l.machineID, key), res.scan.FileIdentity)
		if i == 0 && next.File != "" {
			resume.ResumedFiles = appendResumedFile(resume.ResumedFiles, rotation)
		} else if slices.Contains(resume.ResumedFiles, rotation) {
			resume = cursor{Phase: strata.LocationLive, After: key, ResumedFiles: resume.ResumedFiles}
			continue
		}
		if res.scan.Aggregate != nil {
			out.ScannedFiles++
			out.ScannedBytes += res.scan.Scanned
			if res.scan.Aggregate.TotalMatched > 0 {
				out.MatchedFiles++
				agg.Merge(*res.scan.Aggregate)
			}
		}
		if res.scan.Next != nil {
			if res.scan.FileIdentity == "" {
				return strata.NodeAggregateResult{}, fmt.Errorf("cannot resume aggregation for %q without its file identity", f.Name)
			}
			out.Next = (cursor{Phase: strata.LocationLive, File: key, Pos: *res.scan.Next, FileIdentity: res.scan.FileIdentity, ResumedFiles: resume.ResumedFiles}).encode()
			break
		}
		if req.IncludeFingerprints && f.Fingerprint != "" {
			out.Fingerprints = append(out.Fingerprints, archiveIdentity(f))
		}
		resume = cursor{Phase: strata.LocationLive, After: key, ResumedFiles: resume.ResumedFiles}
	}
	out.Aggregate = agg.Snapshot(0)
	return out, nil
}

func (l *NodeReader) scanAggregateFile(ctx context.Context, f strata.FileInfo, pos strata.ScanPosition, identity string, opts content.ScanOptions) (strata.ScanResult, error) {
	file, reader, err := l.openContent(ctx, f.Source, f.Name, identity)
	if err != nil {
		return strata.ScanResult{}, err
	}
	defer file.Close()
	var current string
	if identified, ok := file.(interface{ FileIdentity(string) (string, error) }); ok {
		current, err = identified.FileIdentity(identity)
		if err != nil {
			return strata.ScanResult{}, err
		}
	}
	if (identity != "" && identity != current) || pos.Offset > file.Size() {
		return strata.ScanResult{}, strata.ErrOnlineFileChanged
	}
	scan, err := reader.ScanAggregateFrom(ctx, pos, opts)
	if leased, ok := file.(leasedFile); ok {
		if err == nil && scan.Next != nil && current != "" {
			leased.Retain(current)
		} else if identity != "" {
			leased.Release(identity)
		}
	}
	scan.FileIdentity = current
	return scan, err
}

type agentSearchCursor struct {
	MTime     int64               `json:"m,omitzero"`
	Key       string              `json:"k,omitzero"`
	File      string              `json:"f,omitzero"`
	Pos       strata.ScanPosition `json:"o,omitzero"`
	FI        string              `json:"fi,omitzero"`
	Skip      int64               `json:"s,omitzero"`
	SkipCount int                 `json:"sc,omitzero"`
}

func encodeAgentSearchCursor(c agentSearchCursor) string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeAgentSearchCursor(s string) (agentSearchCursor, error) {
	var c agentSearchCursor
	if s == "" {
		return c, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || json.Unmarshal(data, &c) != nil {
		return c, fmt.Errorf("%w: invalid agent search cursor", strata.ErrInvalidInput)
	}
	return c, nil
}

func compareLiveDesc(a, b strata.FileInfo) int {
	return cmp.Or(
		cmp.Compare(b.ModifyTime.UnixNano(), a.ModifyTime.UnixNano()),
		cmp.Compare(a.Source, b.Source),
		cmp.Compare(a.Name, b.Name),
	)
}

// Search scans matching live files newest-first (modify_time DESC) in parallel
// and returns hits in deterministic newest-first order up to req.MaxMatches.
func (l *NodeReader) Search(ctx context.Context, req strata.NodeSearchRequest) (strata.NodeSearchResult, error) {
	if _, err := l.matcher(content.Matcher{Text: req.Text, Regex: req.Regex}); err != nil {
		return strata.NodeSearchResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	if _, err := l.redactor(req.Redact); err != nil {
		return strata.NodeSearchResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	next, err := decodeAgentSearchCursor(req.Cursor)
	if err != nil {
		return strata.NodeSearchResult{}, err
	}
	listing, listErr := l.Files(ctx, strata.NodeFilesRequest{
		Source:    req.Source,
		Name:      req.Name,
		Contains:  req.Contains,
		TimeRange: req.TimeRange,
		Limit:     -1,
	})
	var warnings []strata.NodeWarning
	if errors.Is(listErr, strata.ErrIncompleteFileList) {
		warnings = append(warnings, strata.NodeWarning{MachineID: l.machineID, Error: listErr.Error(), IncompleteFileList: true})
	} else if listErr != nil {
		return strata.NodeSearchResult{}, listErr
	}

	files := listing.Files
	if next.File == "" {
		files = slices.DeleteFunc(files, func(f strata.FileInfo) bool { return f.Size == 0 })
	}
	slices.SortFunc(files, compareLiveDesc)
	if next.Key != "" || next.MTime != 0 {
		boundary := strata.FileInfo{ModifyTime: time.Unix(0, next.MTime)}
		boundary.Source, boundary.Name, _ = strata.CutFileCursor(next.Key)
		files = slices.DeleteFunc(files, func(f strata.FileInfo) bool {
			return compareLiveDesc(f, boundary) <= 0
		})
	}
	if next.File != "" {
		source, name, ok := strata.CutFileCursor(next.File)
		if !ok || source == "" || name == "" {
			return strata.NodeSearchResult{}, fmt.Errorf("%w: invalid agent search file", strata.ErrInvalidInput)
		}
		files = slices.DeleteFunc(files, func(f strata.FileInfo) bool {
			return f.Source == source && f.Name == name
		})
		files = append([]strata.FileInfo{{Location: strata.LocationLive, MachineID: l.machineID, Source: source, Name: name, ModifyTime: time.Unix(0, next.MTime)}}, files...)
	}

	maxMatches := cmp.Or(req.MaxMatches, DefaultMaxMatches)
	deadline := time.Now().Add(cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, defaultScanTimeout))
	if soft := softDeadlineOf(ctx); !soft.IsZero() && soft.Before(deadline) {
		deadline = soft
	}

	type fileOut struct {
		file strata.FileInfo
		scan strata.ScanResult
		err  error
		ran  bool
	}
	searchCtx, cancelSearch := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelSearch()
		wg.Wait()
	}()
	slots := make([]chan fileOut, len(files))
	for i := range slots {
		slots[i] = make(chan fileOut, 1)
	}
	workers := min(max(runtime.GOMAXPROCS(0), 2), 8, len(files))
	var index atomic.Int64
	for range workers {
		wg.Go(func() {
			for searchCtx.Err() == nil && !aggregateDeadlineReached(deadline) {
				i := int(index.Add(1) - 1)
				if i >= len(files) {
					return
				}
				f := files[i]
				var pos strata.ScanPosition
				var identity string
				var skip int64
				scanMaxMatches := maxMatches
				if i == 0 && next.File != "" {
					pos, identity, skip = next.Pos, next.FI, next.Skip
					scanMaxMatches += next.SkipCount
				}
				scanReq := strata.NodeScanRequest{
					Source:       f.Source,
					Name:         f.Name,
					Text:         req.Text,
					Regex:        req.Regex,
					Before:       req.Before,
					After:        req.After,
					MaxMatches:   scanMaxMatches,
					MaxBytes:     cmp.Or(req.MaxBytes, defaultScanBytes),
					TimeoutMS:    max(int64(1), time.Until(deadline).Milliseconds()),
					Start:        pos,
					FileIdentity: identity,
					Redact:       req.Redact,
					Fields:       req.Fields,
				}
				scan, scanErr := l.Scan(searchCtx, scanReq)
				if scanErr == nil && skip > 0 {
					scan.Hits = slices.DeleteFunc(scan.Hits, func(m strata.Match) bool { return m.Line <= skip })
				}
				if scanErr == nil && req.IncludeFingerprints && len(scan.Hits) > 0 && f.Fingerprint == "" {
					if fp, ok := l.store.(FingerprintProvider); ok {
						f.Fingerprint = fp.SnapshotFingerprint(searchCtx, f)
					}
				}
				slots[i] <- fileOut{file: f, scan: scan, err: scanErr, ran: true}
			}
			// Mark any unassigned slots closed if exited early on deadline/cancel.
		})
	}

	out := strata.NodeSearchResult{Warnings: warnings}
	remaining := maxMatches
	lastFinished := agentSearchCursor{}
	if next.Key != "" || next.MTime != 0 {
		lastFinished = agentSearchCursor{MTime: next.MTime, Key: next.Key}
	}
	for i, slot := range slots {
		f := files[i]
		var res fileOut
		select {
		case res = <-slot:
		case <-ctx.Done():
			return strata.NodeSearchResult{}, ctx.Err()
		case <-time.After(max(time.Until(deadline), 0)):
			res.ran = false
		}
		if err := ctx.Err(); err != nil {
			return strata.NodeSearchResult{}, err
		}
		if !res.ran || errors.Is(res.err, context.DeadlineExceeded) {
			if lastFinished.Key != "" || lastFinished.MTime != 0 {
				out.Next = encodeAgentSearchCursor(lastFinished)
			} else if i == 0 && next.File != "" {
				out.Next = encodeAgentSearchCursor(next)
			}
			cancelSearch()
			break
		}
		if res.err != nil && !errors.Is(res.err, content.ErrBinary) && !errors.Is(res.err, os.ErrNotExist) {
			out.ScannedFiles++
			out.Files = append(out.Files, strata.NodeSearchFile{File: f, Error: res.err.Error()})
			lastFinished = agentSearchCursor{MTime: f.ModifyTime.UnixNano(), Key: strata.LiveFileCursor(f.Source, f.Name)}
			continue
		}
		if res.err != nil {
			lastFinished = agentSearchCursor{MTime: f.ModifyTime.UnixNano(), Key: strata.LiveFileCursor(f.Source, f.Name)}
			continue
		}
		out.ScannedFiles++
		out.ScannedBytes += res.scan.Scanned
		if len(res.scan.Hits) > 0 {
			out.MatchedFiles++
			hits := res.scan.Hits
			more := res.scan.More
			var truncatedAtLine int64
			var skipCount int
			var resumePos strata.ScanPosition
			if len(hits) > remaining {
				hits = hits[:remaining]
				more = true
				truncatedAtLine = hits[len(hits)-1].Line
				skipCount = len(hits)
				if i == 0 && next.File != "" {
					resumePos = next.Pos
					skipCount += next.SkipCount
				}
			} else if more && res.scan.Next != nil {
				resumePos = *res.scan.Next
			}
			remaining -= len(hits)
			resume := (cursor{
				Phase:        strata.LocationLive,
				File:         liveKey(res.file),
				FileIdentity: res.scan.FileIdentity,
			}).encode()
			out.Files = append(out.Files, strata.NodeSearchFile{
				File:         res.file,
				Hits:         hits,
				More:         more,
				FileIdentity: res.scan.FileIdentity,
				Resume:       resume,
			})
			if remaining <= 0 {
				cancelSearch()
				if more && (truncatedAtLine > 0 || res.scan.Next != nil) {
					out.Next = encodeAgentSearchCursor(agentSearchCursor{
						MTime:     f.ModifyTime.UnixNano(),
						File:      strata.LiveFileCursor(f.Source, f.Name),
						Pos:       resumePos,
						FI:        res.scan.FileIdentity,
						Skip:      truncatedAtLine,
						SkipCount: skipCount,
					})
				} else if i+1 < len(files) {
					out.Next = encodeAgentSearchCursor(agentSearchCursor{
						MTime: f.ModifyTime.UnixNano(),
						Key:   strata.LiveFileCursor(f.Source, f.Name),
					})
				}
				break
			}
		}
		if res.scan.Next != nil {
			out.Next = encodeAgentSearchCursor(agentSearchCursor{
				MTime: f.ModifyTime.UnixNano(),
				File:  strata.LiveFileCursor(f.Source, f.Name),
				Pos:   *res.scan.Next,
				FI:    res.scan.FileIdentity,
			})
			break
		}
		lastFinished = agentSearchCursor{MTime: f.ModifyTime.UnixNano(), Key: strata.LiveFileCursor(f.Source, f.Name)}
	}
	return out, nil
}

