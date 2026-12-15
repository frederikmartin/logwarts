package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/frederikmartin/logwarts/internal/db"
	"github.com/spf13/cobra"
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

func TestCommandsReturnErrorsForInvalidArguments(t *testing.T) {
	tests := []struct {
		name string
		cmd  *cobra.Command
		args []string
	}{
		{"unknown session command", sessionCmd, []string{"foo"}},
		{"create without name", sessionCmd, []string{"create"}},
		{"attach without name", sessionCmd, []string{"attach"}},
		{"unknown fields command", fieldsCmd, []string{"foo"}},
	}
	for _, tt := range tests {
		if err := tt.cmd.RunE(tt.cmd, tt.args); err == nil {
			t.Errorf("%s: error = nil, want error", tt.name)
		}
	}
}

func TestImportReturnsErrorForInvalidSource(t *testing.T) {
	previous := source
	source = "ftp"
	t.Cleanup(func() { source = previous })

	if err := importCmd.RunE(importCmd, nil); err == nil {
		t.Error("import with source ftp: error = nil, want error")
	}
}

func TestImportFilesReturnsErrorForFailedFile(t *testing.T) {
	conn, err := db.Connect("")
	if err != nil {
		t.Fatalf("db.Connect() error = %v", err)
	}
	defer conn.Close()
	if err := db.EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("db.EnsureLogTable() error = %v", err)
	}
	sample, err := filepath.Abs("../../testdata/sample.log")
	if err != nil {
		t.Fatalf("filepath.Abs() error = %v", err)
	}

	if err := importFiles(conn, "test", []string{sample}); err != nil {
		t.Errorf("importFiles() with valid file error = %v, want nil", err)
	}
	missing := filepath.Join(t.TempDir(), "missing.log")
	if err := importFiles(conn, "test", []string{sample, missing}); err == nil {
		t.Error("importFiles() with missing file error = nil, want error")
	}
}

func TestListLogFilesMissingDir(t *testing.T) {
	if _, err := listLogFiles(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("listLogFiles() error = nil, want error")
	}
}
