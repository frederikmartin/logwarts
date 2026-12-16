package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/frederikmartin/logwarts/internal/db"
	"github.com/frederikmartin/logwarts/internal/session"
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

func executeCommand(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&out)
	rootCmd.SetArgs(args)
	t.Cleanup(func() {
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
		rootCmd.SetArgs(nil)
	})
	err := rootCmd.Execute()
	return out.String(), err
}

func TestCommandsReturnErrorsForInvalidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"session", "foo"},
		{"session", "create"},
		{"session", "create", "a", "b"},
		{"session", "attach"},
		{"session", "list", "x"},
		{"session", "kill", "a", "b"},
		{"fields", "foo"},
		{"fields", "list", "x"},
	} {
		if _, err := executeCommand(t, args...); err == nil {
			t.Errorf("logwarts %s: error = nil, want error", strings.Join(args, " "))
		}
	}
}

func TestGroupCommandsShowHelp(t *testing.T) {
	tests := []struct {
		args []string
		want []string
	}{
		{[]string{"session"}, []string{"create", "attach", "list", "kill"}},
		{[]string{"fields"}, []string{"list"}},
	}
	for _, tt := range tests {
		out, err := executeCommand(t, tt.args...)
		if err != nil {
			t.Errorf("logwarts %s: error = %v, want nil", strings.Join(tt.args, " "), err)
		}
		for _, want := range tt.want {
			if !strings.Contains(out, want) {
				t.Errorf("logwarts %s: help does not contain %q", strings.Join(tt.args, " "), want)
			}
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

func setSourceFlag(t *testing.T, value string) {
	t.Helper()
	flag := importCmd.Flags().Lookup("source")
	previous := flag.Value.String()
	if err := importCmd.Flags().Set("source", value); err != nil {
		t.Fatalf("set --source error = %v", err)
	}
	t.Cleanup(func() {
		flag.Value.Set(previous)
		flag.Changed = false
	})
}

func TestReadFileList(t *testing.T) {
	path := filepath.Join(t.TempDir(), "files.txt")
	if err := os.WriteFile(path, []byte("a.log\n  b.log.gz  \n\n"), 0o644); err != nil {
		t.Fatalf("write file list error = %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open file list error = %v", err)
	}
	defer file.Close()

	files, err := readFileList(file)
	if err != nil {
		t.Fatalf("readFileList() error = %v", err)
	}
	if want := []string{"a.log", "b.log.gz"}; !slices.Equal(files, want) {
		t.Errorf("readFileList() = %v, want %v", files, want)
	}
}

func TestImportRejectsFileArgumentsWithS3Source(t *testing.T) {
	setSourceFlag(t, "s3")

	if err := importCmd.RunE(importCmd, []string{"a.log"}); err == nil {
		t.Error("import a.log --source=s3: error = nil, want error")
	}
}

func TestImportFileArguments(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	if err := session.Init(); err != nil {
		t.Fatalf("session.Init() error = %v", err)
	}
	t.Cleanup(func() { session.Close() })
	dbPath := filepath.Join(home, "logwarts.duckdb")
	if err := session.CreateSession("t", dbPath); err != nil {
		t.Fatalf("session.CreateSession() error = %v", err)
	}
	sample, err := filepath.Abs("../../testdata/sample.log")
	if err != nil {
		t.Fatalf("filepath.Abs() error = %v", err)
	}

	if err := importCmd.RunE(importCmd, []string{sample}); err != nil {
		t.Fatalf("import %s error = %v", sample, err)
	}

	conn, err := db.Connect(dbPath)
	if err != nil {
		t.Fatalf("db.Connect() error = %v", err)
	}
	defer conn.Close()
	if count, err := db.LogCount(conn, "t"); err != nil || count != 20 {
		t.Errorf("db.LogCount() = %d, %v, want 20, nil", count, err)
	}
}

func TestListLogFilesMissingDir(t *testing.T) {
	if _, err := listLogFiles(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("listLogFiles() error = nil, want error")
	}
}
