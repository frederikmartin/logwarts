package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/frederikmartin/logwarts/internal/db"
	"github.com/frederikmartin/logwarts/internal/session"
	"github.com/spf13/cobra"
)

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

	if err := importFiles(context.Background(), conn, "test", []string{sample}); err != nil {
		t.Errorf("importFiles() with valid file error = %v, want nil", err)
	}
	missing := filepath.Join(t.TempDir(), "missing.log")
	if err := importFiles(context.Background(), conn, "test", []string{sample, missing}); err == nil {
		t.Error("importFiles() with missing file error = nil, want error")
	}
}

func TestImportFilesStopsWhenCanceled(t *testing.T) {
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
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := importFiles(ctx, conn, "test", []string{sample}); !errors.Is(err, context.Canceled) {
		t.Errorf("importFiles() error = %v, want %v", err, context.Canceled)
	}
	if count, err := db.LogCount(conn, "test"); err != nil || count != 0 {
		t.Errorf("db.LogCount() = %d, %v, want 0, nil", count, err)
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

func setupTestSession(t *testing.T) (string, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	if err := session.Init(); err != nil {
		t.Fatalf("session.Init() error = %v", err)
	}
	t.Cleanup(func() { session.Close() })
	dbPath := filepath.Join(home, "logwarts.duckdb")
	if _, err := session.CreateSession("t", dbPath); err != nil {
		t.Fatalf("session.CreateSession() error = %v", err)
	}
	sample, err := filepath.Abs("../../testdata/sample.log")
	if err != nil {
		t.Fatalf("filepath.Abs() error = %v", err)
	}
	return dbPath, sample
}

func resetFormatFlag(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		outputFormat = "table"
		for _, cmd := range []*cobra.Command{queryCmd, statsCmd} {
			cmd.Flags().Lookup("format").Changed = false
		}
	})
}

func TestQueryOutputFormats(t *testing.T) {
	_, sample := setupTestSession(t)
	if _, err := executeCommand(t, "import", sample); err != nil {
		t.Fatalf("import %s error = %v", sample, err)
	}
	resetFormatFlag(t)
	query := "SELECT type, elb_status_code, time FROM alb_logs ORDER BY time LIMIT 2"

	tests := []struct {
		format string
		want   string
	}{
		{"csv", "type,elb_status_code,time\nhttp,200,2018-11-30 22:24:10.186641\nhttps,404,2018-11-30 22:25:15.786541\n"},
		{"jsonl", `{"type":"http","elb_status_code":200,"time":"2018-11-30 22:24:10.186641"}` + "\n" +
			`{"type":"https","elb_status_code":404,"time":"2018-11-30 22:25:15.786541"}` + "\n"},
	}
	for _, tt := range tests {
		out, err := executeCommand(t, "query", "--format", tt.format, query)
		if err != nil {
			t.Fatalf("query --format %s error = %v", tt.format, err)
		}
		if out != tt.want {
			t.Errorf("query --format %s =\n%s\nwant\n%s", tt.format, out, tt.want)
		}
	}
}

func TestUnknownFormatFailsBeforeDatabaseAccess(t *testing.T) {
	resetFormatFlag(t)
	for _, args := range [][]string{
		{"query", "--format", "xml", "SELECT 1"},
		{"stats", "--format", "xml"},
	} {
		if _, err := executeCommand(t, args...); err == nil || !strings.Contains(err.Error(), "unknown output format") {
			t.Errorf("logwarts %s: error = %v, want unknown output format", strings.Join(args, " "), err)
		}
	}
}

func TestImportFileArguments(t *testing.T) {
	dbPath, sample := setupTestSession(t)

	if _, err := executeCommand(t, "import", sample); err != nil {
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
