package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Files lists local files across agents. Unreachable agents become warnings.
func (c *Client) Files(
	ctx context.Context,
	machineID string,
	req strata.LocalFilesRequest,
) (strata.NodeFileListing, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return strata.NodeFileListing{}, err
	}
	if req.Snapshot != "" && !slices.ContainsFunc(nodes, func(node strata.NodeLease) bool {
		return node.MachineID == req.AfterMachine
	}) {
		return strata.NodeFileListing{}, strata.ErrFileSnapshotExpired
	}
	type answer struct {
		err       error
		files     []strata.FileInfo
		snapshots map[string]string
		warn      *strata.NodeWarning
	}
	answers := make([]answer, len(nodes))
	filesCtx, cancelFiles := context.WithCancel(ctx)
	defer cancelFiles()
	var wg sync.WaitGroup
	var nextNode atomic.Int64
	fetch := func(i int, node strata.NodeLease) {
		if err := filesCtx.Err(); err != nil {
			if req.Snapshot != "" && node.MachineID == req.AfterMachine {
				answers[i].err = err
				return
			}
			answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error()}
			return
		}
		request := &pb.ListFilesRequest{
			Source: req.Source, Name: req.Name, Contains: req.Contains,
			StartUnix: req.TimeRange.Start, EndUnix: req.TimeRange.End,
			PageSize: fileListPageSize, IncludeFingerprint: req.IncludeFingerprint, TrackSnapshot: req.TrackSnapshot,
		}
		after := ""
		if node.MachineID == req.AfterMachine {
			after = req.After
			request.Snapshot = req.Snapshot
		}
		for {
			if req.Limit > 0 {
				request.PageSize = uint32(min(fileListPageSize, req.Limit-len(answers[i].files)))
			}
			var resp *pb.ListFilesResponse
			var trailer metadata.MD
			err := c.call(filesCtx, node, func(ctx context.Context, agent pb.AgentServiceClient) (err error) {
				request.After = []byte(after)
				resp, err = agent.ListFiles(ctx, request, grpc.Trailer(&trailer))
				return err
			})
			if err != nil {
				if request.Snapshot != "" || errors.Is(err, strata.ErrFileSnapshotExpired) {
					answers[i].err = err
					cancelFiles()
					return
				}
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error(), IncompleteFileList: after != ""}
				return
			}
			if warnings := trailer.Get(fileListWarningTrailer); len(warnings) > 0 {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: warnings[0], IncompleteFileList: true}
			}
			for _, f := range resp.GetFiles() {
				if strata.LocalFileCursor(f.GetSource(), f.GetName()) <= after {
					continue
				}
				file := fileFromPB(f, node.MachineID)
				version := resp.GetSourceSnapshots()[file.Source]
				if version == "" && (req.TrackSnapshot || request.Snapshot != "") {
					answers[i].err = fmt.Errorf("node %s: file listing for source %q has no snapshot version", node.MachineID, file.Source)
					cancelFiles()
					return
				}
				if previous := answers[i].snapshots[file.Source]; previous != "" && previous != version {
					answers[i].err = strata.ErrFileSnapshotExpired
					cancelFiles()
					return
				}
				if version != "" {
					if answers[i].snapshots == nil {
						answers[i].snapshots = make(map[string]string)
					}
					answers[i].snapshots[file.Source] = version
				}
				answers[i].files = append(answers[i].files, file)
				if req.Limit > 0 && len(answers[i].files) == req.Limit {
					return
				}
			}
			next := string(resp.GetNext())
			if next == "" {
				return
			}
			if next <= after {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: "agent returned a non-advancing file cursor", IncompleteFileList: true}
				return
			}
			after = next
			source, _, valid := strata.CutFileCursor(next)
			if !valid || len(resp.GetFiles()) == 0 {
				answers[i].err = strata.ErrFileSnapshotExpired
				cancelFiles()
				return
			}
			request.Snapshot = resp.GetSourceSnapshots()[source]
		}
	}
	for range min(c.cfg.Concurrency, len(nodes)) {
		wg.Go(func() {
			for {
				i := int(nextNode.Add(1) - 1)
				if i >= len(nodes) {
					return
				}
				node := nodes[i]
				if node.MachineID >= req.AfterMachine {
					fetch(i, node)
				}
			}
		})
	}
	wg.Wait()
	total := 0
	for _, a := range answers {
		if a.err != nil {
			return strata.NodeFileListing{}, a.err
		}
		total += len(a.files)
	}
	var result strata.NodeFileListing
	if total > 0 {
		result.Files = make([]strata.FileInfo, 0, total)
	}
	for i, a := range answers {
		result.Files = append(result.Files, a.files...)
		if len(a.snapshots) > 0 {
			if result.Snapshots == nil {
				result.Snapshots = make(map[string]map[string]string)
			}
			result.Snapshots[nodes[i].MachineID] = a.snapshots
		}
		if a.warn != nil {
			result.Warnings = append(result.Warnings, *a.warn)
		}
	}
	return result, nil
}
