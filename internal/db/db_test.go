package db

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/frederikmartin/logwarts/internal/session"
)

func setupImportTest(t *testing.T) *sql.DB {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	if err := session.Init(); err != nil {
		t.Fatalf("session.Init() error = %v", err)
	}
	t.Cleanup(func() { session.Close() })
	if err := session.CreateSession("test", "unused.duckdb"); err != nil {
		t.Fatalf("session.CreateSession() error = %v", err)
	}

	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := InitializeLogTable(conn); err != nil {
		t.Fatalf("InitializeLogTable() error = %v", err)
	}
	return conn
}

func sampleLines(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile("../../testdata/sample.log")
	if err != nil {
		t.Fatalf("read sample.log error = %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	for i, line := range lines {
		lines[i] = strings.TrimSuffix(line, `"-"`) + `"TransformSuccess"`
	}
	return lines
}

func writeLogFile(t *testing.T, lines []string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.log")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write log file error = %v", err)
	}
	return path
}

func countRows(t *testing.T, conn *sql.DB, where string) int {
	t.Helper()
	var n int
	if err := conn.QueryRow("SELECT count(*) FROM alb_logs_test WHERE " + where).Scan(&n); err != nil {
		t.Fatalf("count rows error = %v", err)
	}
	return n
}

func TestImportLogFileWithAppendedFields(t *testing.T) {
	tests := []struct {
		name   string
		suffix string
	}{
		{"known fields only", ""},
		{"three new fields", " 10.0.0.1 - -"},
		{"four new fields", ` 10.0.0.1 - - "future"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := setupImportTest(t)
			lines := sampleLines(t)
			for i := range lines {
				lines[i] += tt.suffix
			}

			if err := ImportLogFile(conn, writeLogFile(t, lines)); err != nil {
				t.Fatalf("ImportLogFile() error = %v", err)
			}

			if got := countRows(t, conn, "true"); got != 20 {
				t.Errorf("rows = %d, want 20", got)
			}
			aligned := "request_transform_status = 'TransformSuccess' AND conn_trace_id LIKE 'TID_%'"
			if got := countRows(t, conn, aligned); got != 20 {
				t.Errorf("rows with aligned fields = %d, want 20", got)
			}
		})
	}
}

func TestImportLogFileWithMissingFields(t *testing.T) {
	conn := setupImportTest(t)
	line := "http 2018-11-30T22:24:10.186641Z app/my-loadbalancer/50dc6c495c0c9188 203.0.113.10:54321 10.0.0.55:80 0.001 0.002 0.001 200 200 50 500"

	if err := ImportLogFile(conn, writeLogFile(t, []string{line})); err != nil {
		t.Fatalf("ImportLogFile() error = %v", err)
	}

	if got := countRows(t, conn, "sent_bytes = 500 AND request IS NULL"); got != 1 {
		t.Errorf("rows padded with NULL = %d, want 1", got)
	}
}

func TestImportLogFileSkipsInvalidLines(t *testing.T) {
	conn := setupImportTest(t)
	lines := sampleLines(t)
	lines = append([]string{"garbage line", "http not-a-time"}, lines...)

	if err := ImportLogFile(conn, writeLogFile(t, lines)); err != nil {
		t.Fatalf("ImportLogFile() error = %v", err)
	}

	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
}

func TestDeleteLogsDropsOnlyNamedTable(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()

	for _, name := range []string{"alb_logs_first", "alb_logs_second"} {
		if _, err := conn.Exec("CREATE TABLE " + name + " (type VARCHAR)"); err != nil {
			t.Fatalf("CREATE TABLE %s error = %v", name, err)
		}
	}

	if err := DeleteLogs(conn, "first"); err != nil {
		t.Fatalf("DeleteLogs() error = %v", err)
	}

	rows, err := conn.Query("SELECT table_name FROM information_schema.tables ORDER BY table_name")
	if err != nil {
		t.Fatalf("list tables error = %v", err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan error = %v", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows error = %v", err)
	}

	if len(tables) != 1 || tables[0] != "alb_logs_second" {
		t.Errorf("tables = %v, want [alb_logs_second]", tables)
	}
}
