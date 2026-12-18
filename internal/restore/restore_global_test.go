package restore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestFailedMergeGroupCannotCommitLaterFragments(t *testing.T) {
	output := t.TempDir()
	session, err := newRestoreSession(output, false)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := session.work.Close(); err != nil {
		t.Fatal(err)
	}
	merger := restoreMerger{
		ctx:     context.Background(),
		session: session,
		cfg:     Config{Decompress: true, Existing: "overwrite"},
	}
	entry := &strata.File{
		ID:         1,
		SourceName: "global",
		Name:       "file",
		Object:     strata.ArchivedObject{Compressed: false},
	}
	if err := merger.consume(&restoreDownload{entry: entry, target: "global/file"}); err == nil {
		t.Fatal("closed workspace accepted")
	}
	session.work, err = session.root.OpenRoot(session.workName)
	if err != nil {
		t.Fatal(err)
	}
	file, err := session.work.Create("later")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(file, "partial"); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := merger.consume(&restoreDownload{entry: entry, target: "global/file", path: "later"}); err != nil {
		t.Fatal(err)
	}
	if err := merger.flush(false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(output, "global/file")); !os.IsNotExist(err) {
		t.Fatalf("partial group committed: %v", err)
	}
}

type interruptedRestoreHistory struct {
	entry *strata.File
	err   error
}

func (h interruptedRestoreHistory) Walk(_ context.Context, _ strata.Filter, visit func(*strata.File) error) error {
	if err := visit(h.entry); err != nil {
		return err
	}
	return h.err
}

func TestInterruptedMergePreservesExistingTarget(t *testing.T) {
	output := t.TempDir()
	target := filepath.Join(output, "global/file")
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("history scan interrupted")
	entry := &strata.File{
		ID:         1,
		SourceName: "global",
		Name:       "file",
		Object:     strata.ArchivedObject{Key: "object", Compressed: false},
	}
	service, err := NewService(
		Config{Output: output, Mode: ModeMerge, Decompress: true},
		interruptedRestoreHistory{entry: entry, err: cause},
		&memoryObjectStore{objects: map[string][]byte{"object": []byte("partial")}},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{SourceName: "global"}}); !errors.Is(err, cause) {
		t.Fatalf("error=%v", err)
	}
	assertFileContent(t, target, "original")
}

func TestRestorePathIgnoresObjectKey(t *testing.T) {
	entry := &strata.File{
		SourceName: "global",
		Name:       "file",
		Object:     strata.ArchivedObject{Key: "arbitrary-key"},
	}
	first, err := restorePath(entry, ModeLatest, true)
	if err != nil {
		t.Fatal(err)
	}
	entry.Object.Key = "../completely-different-key"
	second, err := restorePath(entry, ModeLatest, true)
	if err != nil || first != second || first != "global/file" {
		t.Fatalf("path depends on object key: %s %s %v", first, second, err)
	}
}

func (h interruptedRestoreHistory) WalkLatest(
	ctx context.Context,
	criteria strata.Filter,
	visit func(*strata.File) error,
) error {
	return h.Walk(ctx, criteria, visit)
}
