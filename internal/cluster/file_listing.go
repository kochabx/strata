package cluster

import (
	"context"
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
	type answer struct {
		files []strata.FileInfo
		warn  *strata.NodeWarning
	}
	answers := make([]answer, len(nodes))
	var wg sync.WaitGroup
	var nextNode atomic.Int64
	fetch := func(i int, node strata.NodeLease) {
		if err := ctx.Err(); err != nil {
			answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error()}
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
			if req.Limit > 0 {
				request.PageSize = uint32(min(fileListPageSize, req.Limit-len(answers[i].files)))
			}
			var resp *pb.ListFilesResponse
			var trailer metadata.MD
			err := c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) (err error) {
				request.After = []byte(after)
				resp, err = agent.ListFiles(ctx, request, grpc.Trailer(&trailer))
				return err
			})
			if err != nil {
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
				answers[i].files = append(answers[i].files, fileFromPB(f, node.MachineID))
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
