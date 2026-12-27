package cluster

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
)

// Files lists live files across agents. Unreachable agents become warnings.
func (c *Client) Files(
	ctx context.Context,
	machineID string,
	req strata.NodeFilesRequest,
) (strata.NodeFileListing, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return strata.NodeFileListing{}, err
	}
	slices.SortFunc(nodes, func(a, b strata.NodeLease) int {
		return strings.Compare(a.MachineID, b.MachineID)
	})
	if req.AfterMachine != "" {
		nodes = slices.DeleteFunc(nodes, func(n strata.NodeLease) bool {
			return n.MachineID < req.AfterMachine
		})
	}
	type answer struct {
		files []strata.FileInfo
		warn  *strata.NodeWarning
	}
	answers := make([]answer, len(nodes))
	fetch := func(i int, node strata.NodeLease, limit int) {
		if err := ctx.Err(); err != nil {
			return
		}
		request := &pb.ListFilesRequest{
			Source: req.Source, Name: req.Name, Contains: req.Contains,
			StartUnix: req.TimeRange.Start, EndUnix: req.TimeRange.End,
			PageSize: fileListPageSize, IncludeFingerprint: req.IncludeFingerprint,
		}
		after := ""
		if node.MachineID == req.AfterMachine {
			after = req.After
		}
		for {
			if limit > 0 {
				request.PageSize = uint32(min(fileListPageSize, limit-len(answers[i].files)))
			}
			var respFiles []*pb.FileInfo
			var next string
			var warnings []string
			err := c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) error {
				request.After = []byte(after)
				stream, err := agent.ListFiles(ctx, request)
				if err != nil {
					return err
				}
				for {
					chunk, recvErr := stream.Recv()
					if errors.Is(recvErr, io.EOF) {
						warnings = stream.Trailer().Get(fileListWarningTrailer)
						return nil
					}
					if recvErr != nil {
						return recvErr
					}
					respFiles = append(respFiles, chunk.GetFiles()...)
					if len(chunk.GetNext()) > 0 {
						next = string(chunk.GetNext())
					}
				}
			})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error(), IncompleteFileList: after != ""}
				return
			}
			if len(warnings) > 0 {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: warnings[0], IncompleteFileList: true}
			}
			for _, f := range respFiles {
				if strata.LiveFileCursor(f.GetSource(), f.GetName()) <= after {
					continue
				}
				answers[i].files = append(answers[i].files, fileFromPB(f, node.MachineID))
				if limit > 0 && len(answers[i].files) == limit {
					return
				}
			}
			if next == "" {
				return
			}
			if next <= after {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: "agent returned a non-advancing file cursor", IncompleteFileList: true}
				return
			}
			after = next
		}
	}
	if req.Limit > 0 {
		remaining := req.Limit
		for i, node := range nodes {
			if ctx.Err() != nil || remaining <= 0 {
				break
			}
			fetch(i, node, remaining)
			remaining -= len(answers[i].files)
		}
	} else {
		var wg sync.WaitGroup
		var nextNode atomic.Int64
		for range min(c.cfg.Concurrency, len(nodes)) {
			wg.Go(func() {
				for {
					if ctx.Err() != nil {
						return
					}
					i := int(nextNode.Add(1) - 1)
					if i >= len(nodes) {
						return
					}
					fetch(i, nodes[i], 0)
				}
			})
		}
		wg.Wait()
	}
	if err := ctx.Err(); err != nil {
		return strata.NodeFileListing{}, err
	}
	total := 0
	for _, a := range answers {
		total += len(a.files)
	}
	var result strata.NodeFileListing
	if total > 0 {
		result.Files = make([]strata.FileInfo, 0, total)
	}
	for _, a := range answers {
		result.Files = append(result.Files, a.files...)
		if a.warn != nil {
			result.Warnings = append(result.Warnings, *a.warn)
		}
	}
	return result, nil
}
