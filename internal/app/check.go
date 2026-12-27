package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/cluster"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/strata"
)

// CheckResult is one self-check outcome.
type CheckResult struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitzero"`
}

// Roles accepted by Check.
const (
	RoleRun    = "run"
	RoleAgent  = "agent"
	RoleServer = "server"
)

type checkPlan struct {
	mode    strata.Mode
	sources []config.Source
	cluster config.Cluster
	agent   bool // registers and serves live reads
}

func loadCheckPlan(ctx context.Context, path, role string) (checkPlan, error) {
	switch role {
	case RoleAgent:
		cfg, err := config.LoadAgent(ctx, path)
		if err != nil {
			return checkPlan{}, err
		}
		return checkPlan{mode: cfg.Mode, sources: cfg.Sources, cluster: cfg.Cluster, agent: true}, nil
	case RoleServer:
		cfg, err := config.LoadServer(ctx, path)
		if err != nil {
			return checkPlan{}, err
		}
		return checkPlan{mode: cfg.Mode, cluster: cfg.Cluster}, nil
	case RoleRun, "":
		cfg, err := config.Load(ctx, path)
		if err != nil {
			return checkPlan{}, err
		}
		return checkPlan{mode: cfg.Mode, sources: cfg.Sources, cluster: cfg.Cluster, agent: true}, nil
	}
	return checkPlan{}, fmt.Errorf("role must be run, agent or server")
}

// Check verifies, for a role: configuration, database and schema, object
// storage access, machine identity, source permissions and the cluster setup.
// Every check runs; failures do not stop the others.
func Check(ctx context.Context, path, role string) []CheckResult {
	var results []CheckResult
	add := func(name string, err error, detail string) {
		result := CheckResult{Name: name, OK: err == nil, Detail: detail}
		if err != nil {
			result.Detail = err.Error()
		}
		results = append(results, result)
	}
	plan, err := loadCheckPlan(ctx, path, role)
	add("config", err, "role "+role)
	if err != nil {
		return results
	}

	checkCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var db *pgxpool.Pool
	if plan.mode.HasArchive() {
		conn, cleanup, err := initializeCheckDatabase(checkCtx, path)
		if err == nil {
			defer cleanup()
			db = conn
			err = postgres.CheckSchema(checkCtx, db)
		}
		add("database", err, "connected; schema present")
		if admin, err := initializeStorageAdmin(checkCtx, path); err != nil {
			add("storage", err, "")
		} else if checks, err := admin.Check(checkCtx); err != nil {
			add("storage", err, "")
		} else {
			for _, c := range checks {
				results = append(results, CheckResult{Name: "storage." + c.Name, OK: c.OK, Detail: c.Error})
			}
		}
	}

	if plan.agent {
		first, err := fs.MachineID()
		second, err2 := fs.MachineID()
		switch {
		case err != nil || err2 != nil:
			add("machine-id", fmt.Errorf("read machine ID: %v", cmpErr(err, err2)), "")
		case first != second:
			add("machine-id", fmt.Errorf("machine ID is not stable (%s, %s); mount /etc/machine-id", first, second), "")
		default:
			detail := first
			if _, err := os.Stat("/etc/machine-id"); err != nil {
				detail += " (fallback; /etc/machine-id is missing)"
			}
			add("machine-id", nil, detail)
		}
		for _, source := range plan.sources {
			if plan.mode.HasArchive() {
				add("source."+source.Name, checkSourceAccess(source.Path), source.Path+": read, write and delete")
			} else {
				add("source."+source.Name, checkSourceReadable(source.Path), source.Path+": read")
			}
		}
	}

	if plan.mode.HasOnline() && plan.cluster.Enabled {
		add("cluster.token", nil, "set")
		switch {
		case plan.agent:
			advertise, err := cluster.ResolveAdvertiseURL(plan.cluster.Agent.AdvertiseURL, plan.cluster.Agent.Address)
			add("cluster.advertise", err, advertise)
			_, _, addressErr := net.SplitHostPort(plan.cluster.Agent.Address)
			add("cluster.agent.address", addressErr, plan.cluster.Agent.Address)
		case !plan.agent && plan.mode == strata.ModeOnline:
			client, cleanup, err := clusterNodesWithDiscovery(plan.cluster)
			if err != nil {
				add("cluster.nodes", err, "")
				break
			}
			defer cleanup()
			nodes, err := client.Nodes(checkCtx)
			if err == nil && len(plan.cluster.Server.Discovery.Endpoints) > 0 && len(nodes) == 0 {
				err = fmt.Errorf("no configured agent responded")
			}
			add("cluster.nodes", err, fmt.Sprintf("%d live agents", len(nodes)))
			if err == nil {
				results = append(results, checkClientNodes(checkCtx, client, nodes)...)
			}
		case !plan.agent && db != nil:
			results = append(results, checkNodes(checkCtx, postgres.NewRepository(db), plan.cluster)...)
		}
	}

	return results
}

func cmpErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// checkSourceAccess proves the agent can list, create and delete in the
// source directory, which archiving with reclaim requires.
func checkSourceAccess(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	dir := path
	if !info.IsDir() {
		dir = filepath.Dir(path)
	}
	if _, err := os.ReadDir(dir); err != nil {
		return err
	}
	probe, err := os.CreateTemp(dir, ".strata-check-*")
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}
	probe.Close()
	if err := os.Remove(probe.Name()); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	return nil
}

// checkNodes dials every live agent's internal address.
func checkNodes(ctx context.Context, lister cluster.NodeLister, cfg config.Cluster) []CheckResult {
	nodes, err := lister.ListActiveNodes(ctx)
	if err != nil {
		return []CheckResult{{Name: "cluster.nodes", Detail: err.Error()}}
	}
	results := []CheckResult{{Name: "cluster.nodes", OK: true, Detail: fmt.Sprintf("%d live agents", len(nodes))}}
	// An authenticated ListFiles call verifies reachability and the token.
	client, err := clusterClient(cfg, liveNodes(nodes))
	if err != nil {
		return append(results, CheckResult{Name: "cluster.client", Detail: err.Error()})
	}
	defer client.Close()
	return append(results, checkClientNodes(ctx, client, nodes)...)
}

func checkClientNodes(ctx context.Context, client *cluster.Client, nodes []strata.NodeLease) []CheckResult {
	results := make([]CheckResult, 0, len(nodes))
	for _, node := range nodes {
		result := CheckResult{Name: "cluster.node." + node.MachineID, Detail: node.AdvertiseURL}
		listing, err := client.Files(ctx, node.MachineID, strata.NodeFilesRequest{Limit: 1})
		switch {
		case err != nil:
			result.Detail = err.Error()
		case len(listing.Warnings) > 0:
			result.Detail = listing.Warnings[0].Error
		default:
			result.OK = true
		}
		results = append(results, result)
	}
	return results
}

// liveNodes serves a fixed lease list to the cluster client.
type liveNodes []strata.NodeLease

func (n liveNodes) ListActiveNodes(context.Context) ([]strata.NodeLease, error) { return n, nil }

func checkSourceReadable(path string) error {
	if err := sourcesReady([]config.Source{{Path: path}}); err != nil {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err == nil && info.IsDir() {
		_, err = file.Readdirnames(1)
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
	return err
}
