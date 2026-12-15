package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestListLogFiles(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.log", "b.log.gz", "c.txt", "d.log.tmp"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatalf("write %s error = %v", name, err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "e.log"), 0o755); err != nil {
		t.Fatalf("mkdir error = %v", err)
	}

	files, err := listLogFiles(dir)
	if err != nil {
		t.Fatalf("listLogFiles() error = %v", err)
	}

	want := []string{filepath.Join(dir, "a.log"), filepath.Join(dir, "b.log.gz")}
	if !slices.Equal(files, want) {
		t.Errorf("listLogFiles() = %v, want %v", files, want)
	}
}

func TestListLogFilesMissingDir(t *testing.T) {
	if _, err := listLogFiles(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("listLogFiles() error = nil, want error")
	}
}
