package fs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestHotFilesSandboxAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "app", "a.log"), []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var names []string
	for file, err := range hot.List(t.Context(), strata.LocalFilesRequest{Source: "logs"}) {
		if err != nil {
			t.Fatal(err)
		}
		if file.BirthTime <= 0 || file.BirthTime > file.ModifyTime.Unix() {
			t.Fatalf("birth=%d modify=%v", file.BirthTime, file.ModifyTime)
		}
		names = append(names, file.Name)
	}
	if len(names) != 1 || names[0] != "app/a.log" {
		t.Fatalf("listed %v", names)
	}
	for _, name := range []string{"../" + filepath.Base(outside) + "/secret", "escape", "/etc/passwd"} {
		if f, err := hot.Open(t.Context(), "logs", name); err == nil {
			f.Close()
			t.Fatalf("opened %q outside the sandbox", name)
		}
	}
	f, err := hot.Open(t.Context(), "logs", "app/a.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Appends after open are invisible to the snapshot.
	appendFile(t, filepath.Join(dir, "app", "a.log"), "three\n")
	data, err := io.ReadAll(io.NewSectionReader(f, 0, 1<<20))
	if err != nil || string(data) != "one\ntwo\n" {
		t.Fatalf("snapshot read %q err=%v", data, err)
	}
	if _, err := hot.Open(t.Context(), "nope", "a"); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("unknown source err=%v", err)
	}
}

func appendFile(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}
