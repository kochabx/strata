package cluster

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

const restartMachine = "restart-agent"

type restartFixtureStore struct{ *fs.HotFiles }

func (s restartFixtureStore) Open(ctx context.Context, source, name string) (query.HotFile, error) {
	return s.HotFiles.Open(ctx, source, name)
}

func TestSnapshotRestartAgentHelper(t *testing.T) {
	root := os.Getenv("STRATA_TEST_RESTART_AGENT_ROOT")
	if root == "" {
		t.Skip("started by TestFileCursorRejectsRestartedAgent")
	}
	store := restartFixtureStore{fs.NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: root}}, 0)}
	srv, err := NewServer(ServerConfig{
		Address: os.Getenv("STRATA_TEST_RESTART_AGENT_ADDR"), Token: token,
		MachineID: restartMachine, InstanceID: os.Getenv("STRATA_TEST_RESTART_AGENT_ID"), Sources: []string{"logs"},
	}, query.NewLocal(restartMachine, store))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	fmt.Println("STRATA_TEST_AGENT_READY=" + srv.Addr())
	_, _ = io.Copy(io.Discard, os.Stdin)
	if err := srv.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func startRestartFixture(t *testing.T, root, addr, id string) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 15*time.Second)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotRestartAgentHelper$")
	cmd.Env = append(os.Environ(), "STRATA_TEST_RESTART_AGENT_ROOT="+root,
		"STRATA_TEST_RESTART_AGENT_ADDR="+addr, "STRATA_TEST_RESTART_AGENT_ID="+id)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		defer close(ready)
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if got, ok := strings.CutPrefix(scan.Text(), "STRATA_TEST_AGENT_READY="); ok {
				ready <- got
			}
		}
		if err := scan.Err(); err != nil {
			t.Errorf("read agent process %s output: %v", id, err)
		}
	}()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		defer cancel()
		_ = in.Close()
		<-drained
		if err := cmd.Wait(); err != nil {
			t.Errorf("agent process %s: %v", id, err)
		}
	}
	t.Cleanup(stop)
	select {
	case got := <-ready:
		if got == "" {
			t.Fatalf("agent process %s exited before listening", id)
		}
		return got, stop
	case <-ctx.Done():
		t.Fatalf("agent process %s did not start: %v", id, ctx.Err())
		return "", nil
	}
}

func TestFileCursorRejectsRestartedAgent(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"a.log", "c.log", "e.log"} {
		if err := os.WriteFile(filepath.Join(root, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}

	addr, stop := startRestartFixture(t, root, "127.0.0.1:0", "first")
	leases := staticNodes{{MachineID: restartMachine, InstanceID: "first", AdvertiseURL: addr, Sources: []string{"logs"}}}
	client, err := NewClient(ClientConfig{Token: token}, &leases)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{Nodes: client})
	req := query.FilesRequest{Limit: 1, Filter: strata.Filter{SourceName: "logs"}}
	first, err := router.Files(t.Context(), req)
	if err != nil || first.NextCursor == "" || len(first.Files) != 1 || first.Files[0].Name != "a.log" {
		t.Fatalf("first page: %+v, %v", first, err)
	}

	stop()
	if err := os.Remove(filepath.Join(root, "c.log")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "0.log"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	rebound, _ := startRestartFixture(t, root, addr, "second")
	leases[0].InstanceID, leases[0].AdvertiseURL = "second", rebound
	req.Cursor = first.NextCursor
	resumed, err := router.Files(t.Context(), req)
	if !errors.Is(err, strata.ErrFileSnapshotExpired) || !strings.Contains(err.Error(), "restart from the first page without the cursor") ||
		len(resumed.Files) != 0 || len(resumed.Warnings) != 0 || resumed.NextCursor != "" {
		t.Fatalf("stale continuation after restart: %+v, %v", resumed, err)
	}
	req.Cursor, req.Limit = "", 10
	fresh, err := router.Files(t.Context(), req)
	if err != nil || len(fresh.Files) != 3 || fresh.Files[0].Name != "0.log" || fresh.Files[1].Name != "a.log" || fresh.Files[2].Name != "e.log" {
		t.Fatalf("fresh listing after restart: %+v, %v", fresh, err)
	}
	req.Cursor = first.NextCursor
	if _, err := router.Files(t.Context(), req); !errors.Is(err, strata.ErrFileSnapshotExpired) {
		t.Fatalf("replacement snapshot accepted the old cursor: %v", err)
	}

}
