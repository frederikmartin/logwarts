package db

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/frederikmartin/logwarts/internal/session"
)

func setupImportTest(t *testing.T) *sql.DB {
	t.Helper()
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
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

func importFile(t *testing.T, conn *sql.DB, sessionName, path string) bool {
	t.Helper()
	result, err := ImportLogFile(context.Background(), conn, sessionName, path)
	if err != nil {
		t.Fatalf("ImportLogFile(%q) error = %v", sessionName, err)
	}
	return result.Imported
}

func importResult(t *testing.T, conn *sql.DB, lines []string) ImportResult {
	t.Helper()
	result, err := ImportLogFile(context.Background(), conn, "test", writeLogFile(t, lines))
	if err != nil {
		t.Fatalf("ImportLogFile() error = %v", err)
	}
	return result
}

func queryInt(t *testing.T, conn *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q error = %v", query, err)
	}
	return n
}

func countRows(t *testing.T, conn *sql.DB, where string) int {
	t.Helper()
	return queryInt(t, conn, "SELECT count(*) FROM alb_logs_test WHERE "+where)
}

const alignedFields = "request_transform_status = 'TransformSuccess' AND conn_trace_id LIKE 'TID_%'"

func createRawTable(t *testing.T, conn *sql.DB, fields []Field, extraColumns ...string) {
	t.Helper()
	columns := append([]string{}, extraColumns...)
	for _, field := range fields {
		columns = append(columns, field.Name+" "+field.Type)
	}
	if _, err := conn.Exec("CREATE TABLE alb_logs_test (" + strings.Join(columns, ", ") + ")"); err != nil {
		t.Fatalf("create raw table error = %v", err)
	}
}

func assertLogColumns(t *testing.T, conn *sql.DB) {
	t.Helper()
	rows, err := conn.Query(`SELECT column_name FROM information_schema.columns WHERE table_name = 'alb_logs_test' ORDER BY ordinal_position`)
	if err != nil {
		t.Fatalf("read columns error = %v", err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan column error = %v", err)
		}
		got = append(got, name)
	}
	want := strings.Split(logFieldNames(), ", ")
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("columns = %v, want %v", got, want)
	}
}

func TestImportLogFileWithAppendedFields(t *testing.T) {
	tests := []struct {
		name          string
		suffix        string
		withIPAddress int
	}{
		{"older fields only", "", 0},
		{"all known fields", " 10.0.0.1 0x8 -", 20},
		{"one unknown field", ` 10.0.0.1 0x8 - "future"`, 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := setupImportTest(t)
			lines := sampleLines(t)
			for i := range lines {
				lines[i] += tt.suffix
			}

			importFile(t, conn, "test", writeLogFile(t, lines))

			if got := countRows(t, conn, "true"); got != 20 {
				t.Errorf("rows = %d, want 20", got)
			}
			if got := countRows(t, conn, alignedFields); got != 20 {
				t.Errorf("rows with aligned fields = %d, want 20", got)
			}
			newFields := "ip_address = '10.0.0.1' AND target_error_code = '0x8' AND elb_error_code IS NULL"
			if got := countRows(t, conn, newFields); got != tt.withIPAddress {
				t.Errorf("rows with new fields = %d, want %d", got, tt.withIPAddress)
			}
		})
	}
}

func TestImportLogFileWithMissingFields(t *testing.T) {
	conn := setupImportTest(t)
	line := "http 2018-11-30T22:24:10.186641Z app/my-loadbalancer/50dc6c495c0c9188 203.0.113.10:54321 10.0.0.55:80 0.001 0.002 0.001 200 200 50 500"

	importFile(t, conn, "test", writeLogFile(t, []string{line}))

	if got := countRows(t, conn, "sent_bytes = 500 AND request IS NULL"); got != 1 {
		t.Errorf("rows padded with NULL = %d, want 1", got)
	}
}

func TestImportLogFileSkipsInvalidLines(t *testing.T) {
	conn := setupImportTest(t)
	lines := sampleLines(t)
	lines = append([]string{"garbage line", "http not-a-time"}, lines...)

	result := importResult(t, conn, lines)

	want := ImportResult{Imported: true, Rows: 20, InvalidLines: 2}
	if result != want {
		t.Errorf("ImportLogFile() = %+v, want %+v", result, want)
	}
	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
}

func TestImportLogFileCountsInvalidLinesPerFile(t *testing.T) {
	conn := setupImportTest(t)
	conn.SetMaxOpenConns(1)
	lines := sampleLines(t)

	tests := []struct {
		name  string
		lines []string
		want  ImportResult
	}{
		{"clean first file", lines[:5], ImportResult{Imported: true, Rows: 5}},
		{"two invalid lines", append([]string{"garbage line", "http not-a-time"}, lines[5:10]...), ImportResult{Imported: true, Rows: 5, InvalidLines: 2}},
		{"clean file after invalid lines", lines[10:15], ImportResult{Imported: true, Rows: 5}},
		{"one invalid line", append([]string{"garbage line"}, lines[15:]...), ImportResult{Imported: true, Rows: 5, InvalidLines: 1}},
	}
	for _, tt := range tests {
		if got := importResult(t, conn, tt.lines); got != tt.want {
			t.Errorf("%s: ImportLogFile() = %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

func TestImportLogFileResultForImportedFile(t *testing.T) {
	conn := setupImportTest(t)
	path := writeLogFile(t, sampleLines(t))
	importFile(t, conn, "test", path)

	result, err := ImportLogFile(context.Background(), conn, "test", path)
	if err != nil {
		t.Fatalf("ImportLogFile() error = %v", err)
	}
	if result != (ImportResult{}) {
		t.Errorf("ImportLogFile() = %+v, want %+v", result, ImportResult{})
	}
}

func TestImportLogFileSkipsImportedFile(t *testing.T) {
	conn := setupImportTest(t)
	path := writeLogFile(t, sampleLines(t))
	copyPath := writeLogFile(t, sampleLines(t))

	if !importFile(t, conn, "test", path) {
		t.Error("first import: imported = false, want true")
	}
	if importFile(t, conn, "test", path) {
		t.Error("second import: imported = true, want false")
	}
	if importFile(t, conn, "test", copyPath) {
		t.Error("import of copy: imported = true, want false")
	}

	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
	recorded := queryInt(t, conn, "SELECT sum(row_count) FROM logwarts_imports WHERE session = 'test'")
	if recorded != 20 {
		t.Errorf("recorded row_count = %d, want 20", recorded)
	}
}

func TestImportLogFileImportsChangedFile(t *testing.T) {
	conn := setupImportTest(t)
	lines := sampleLines(t)

	importFile(t, conn, "test", writeLogFile(t, lines))
	if !importFile(t, conn, "test", writeLogFile(t, lines[:1])) {
		t.Error("import of other content: imported = false, want true")
	}

	if got := countRows(t, conn, "true"); got != 21 {
		t.Errorf("rows = %d, want 21", got)
	}
}

func TestImportLogFileTracksFilesPerSession(t *testing.T) {
	conn := setupImportTest(t)
	if err := EnsureLogTable(conn, "other"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}
	path := writeLogFile(t, sampleLines(t))

	importFile(t, conn, "test", path)
	if !importFile(t, conn, "other", path) {
		t.Error("import into other session: imported = false, want true")
	}

	if got := queryInt(t, conn, "SELECT count(*) FROM alb_logs_other"); got != 20 {
		t.Errorf("rows in other session = %d, want 20", got)
	}
}

func TestImportLogFileFailureIsNotRecorded(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()
	path := writeLogFile(t, sampleLines(t))

	if _, err := ImportLogFile(context.Background(), conn, "test", path); err == nil {
		t.Fatal("ImportLogFile() without log table: error = nil, want error")
	}
	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}

	if !importFile(t, conn, "test", path) {
		t.Error("import after failure: imported = false, want true")
	}
}

func TestImportLogFileWithCanceledContext(t *testing.T) {
	conn := setupImportTest(t)
	path := writeLogFile(t, sampleLines(t))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := ImportLogFile(ctx, conn, "test", path); err == nil {
		t.Fatal("ImportLogFile() with canceled context: error = nil, want error")
	}

	if got := countRows(t, conn, "true"); got != 0 {
		t.Errorf("rows = %d, want 0", got)
	}
	if !importFile(t, conn, "test", path) {
		t.Error("import after canceled import: imported = false, want true")
	}
}

func TestImportLogFileMissingFile(t *testing.T) {
	conn := setupImportTest(t)

	if _, err := ImportLogFile(context.Background(), conn, "test", filepath.Join(t.TempDir(), "missing.log")); err == nil {
		t.Error("ImportLogFile() error = nil, want error")
	}
}

func TestDeleteLogsAllowsReimport(t *testing.T) {
	conn := setupImportTest(t)
	path := writeLogFile(t, sampleLines(t))
	importFile(t, conn, "test", path)

	if err := DeleteLogs(conn, "test"); err != nil {
		t.Fatalf("DeleteLogs() error = %v", err)
	}
	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}

	if !importFile(t, conn, "test", path) {
		t.Error("import after DeleteLogs: imported = false, want true")
	}
	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
}

func TestDeleteLogsKeepsOtherSessions(t *testing.T) {
	conn := setupImportTest(t)
	if err := EnsureLogTable(conn, "other"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}
	path := writeLogFile(t, sampleLines(t))
	importFile(t, conn, "test", path)
	importFile(t, conn, "other", path)

	if err := DeleteLogs(conn, "test"); err != nil {
		t.Fatalf("DeleteLogs() error = %v", err)
	}

	tables := queryInt(t, conn, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'alb_logs_test'")
	if tables != 0 {
		t.Errorf("alb_logs_test tables = %d, want 0", tables)
	}
	if got := queryInt(t, conn, "SELECT count(*) FROM alb_logs_other"); got != 20 {
		t.Errorf("rows in other session = %d, want 20", got)
	}
	if got := queryInt(t, conn, "SELECT count(*) FROM logwarts_imports WHERE session = 'test'"); got != 0 {
		t.Errorf("import records of deleted session = %d, want 0", got)
	}
	if got := queryInt(t, conn, "SELECT count(*) FROM logwarts_imports WHERE session = 'other'"); got != 1 {
		t.Errorf("import records of other session = %d, want 1", got)
	}
}

func TestLogCount(t *testing.T) {
	conn := setupImportTest(t)

	if got, err := LogCount(conn, "missing"); err != nil || got != 0 {
		t.Errorf("LogCount(\"missing\") = %d, %v, want 0, nil", got, err)
	}
	if got, err := LogCount(conn, "test"); err != nil || got != 0 {
		t.Errorf("LogCount(\"test\") before import = %d, %v, want 0, nil", got, err)
	}

	importFile(t, conn, "test", writeLogFile(t, sampleLines(t)))

	if got, err := LogCount(conn, "test"); err != nil || got != 20 {
		t.Errorf("LogCount(\"test\") after import = %d, %v, want 20, nil", got, err)
	}
}

func withTargetTime(t *testing.T, line, value string) string {
	t.Helper()
	const times = " 0.001 0.002 0.001 "
	if !strings.Contains(line, times) {
		t.Fatalf("sample line does not contain %q", times)
	}
	return strings.Replace(line, times, " 0.001 "+value+" 0.001 ", 1)
}

type statsRow struct {
	requests         int64
	noTargetResponse int64
	min, max, avg    sql.NullFloat64
}

func readStats(t *testing.T, rows *sql.Rows) []statsRow {
	t.Helper()
	defer rows.Close()
	var result []statsRow
	for rows.Next() {
		var minute time.Time
		var r statsRow
		if err := rows.Scan(&minute, &r.requests, &r.noTargetResponse, &r.min, &r.max, &r.avg); err != nil {
			t.Fatalf("scan stats error = %v", err)
		}
		result = append(result, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("stats rows error = %v", err)
	}
	return result
}

func assertNear(t *testing.T, name string, got sql.NullFloat64, want float64) {
	t.Helper()
	if !got.Valid || math.Abs(got.Float64-want) > 1e-6 {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func TestGetFilteredStatsIgnoresMissingTargetResponse(t *testing.T) {
	conn := setupImportTest(t)
	base := sampleLines(t)[0]
	nextMinute := strings.Replace(base, "T22:24:", "T22:25:", 1)
	lines := []string{
		withTargetTime(t, base, "0.002"),
		withTargetTime(t, base, "0.004"),
		withTargetTime(t, base, "-1"),
		withTargetTime(t, nextMinute, "-1"),
	}
	importFile(t, conn, "test", writeLogFile(t, lines))

	rows, err := GetFilteredStats(context.Background(), conn, "test", "")
	if err != nil {
		t.Fatalf("GetFilteredStats() error = %v", err)
	}
	stats := readStats(t, rows)

	if len(stats) != 2 {
		t.Fatalf("stats rows = %d, want 2", len(stats))
	}
	first := stats[0]
	if first.requests != 3 || first.noTargetResponse != 1 {
		t.Errorf("first minute requests, no_target_response = %d, %d, want 3, 1", first.requests, first.noTargetResponse)
	}
	assertNear(t, "min_response_time", first.min, 0.002)
	assertNear(t, "max_response_time", first.max, 0.004)
	assertNear(t, "avg_response_time", first.avg, 0.003)

	second := stats[1]
	if second.requests != 1 || second.noTargetResponse != 1 {
		t.Errorf("second minute requests, no_target_response = %d, %d, want 1, 1", second.requests, second.noTargetResponse)
	}
	if second.min.Valid || second.max.Valid || second.avg.Valid {
		t.Errorf("second minute times = %v, %v, %v, want NULL", second.min, second.max, second.avg)
	}
}

func firstProcessingTimes(t *testing.T, conn *sql.DB) [3]float64 {
	t.Helper()
	var times [3]float64
	query := `SELECT request_processing_time::DOUBLE, target_processing_time::DOUBLE, response_processing_time::DOUBLE FROM alb_logs_test ORDER BY time LIMIT 1`
	if err := conn.QueryRow(query).Scan(&times[0], &times[1], &times[2]); err != nil {
		t.Fatalf("read processing times error = %v", err)
	}
	return times
}

func TestImportLogFileStoresExactProcessingTimes(t *testing.T) {
	conn := setupImportTest(t)

	importFile(t, conn, "test", writeLogFile(t, sampleLines(t)[:1]))

	want := [3]float64{0.001, 0.002, 0.001}
	if got := firstProcessingTimes(t, conn); got != want {
		t.Errorf("processing times = %v, want %v", got, want)
	}
}

func TestEnsureLogTableAddsMissingColumns(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()
	createRawTable(t, conn, LogFields[:30])

	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}

	assertLogColumns(t, conn)
	lines := sampleLines(t)
	for i := range lines {
		lines[i] += " 10.0.0.1 - -"
	}
	importFile(t, conn, "test", writeLogFile(t, lines))
	if got := countRows(t, conn, alignedFields+" AND ip_address = '10.0.0.1'"); got != 20 {
		t.Errorf("rows with aligned fields = %d, want 20", got)
	}
}

func TestEnsureLogTableRenamesUnknownFields(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()
	createRawTable(t, conn, append(LogFields[:30:30],
		Field{"unkown_field_1", "VARCHAR"},
		Field{"unkown_field_2", "VARCHAR"},
		Field{"unkown_field_3", "VARCHAR"},
	))
	insert := `INSERT INTO alb_logs_test (type, unkown_field_1, unkown_field_2, unkown_field_3) VALUES ('http', 'm.example.com', '/new', 'TransformSuccess')`
	if _, err := conn.Exec(insert); err != nil {
		t.Fatalf("insert error = %v", err)
	}

	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}

	assertLogColumns(t, conn)
	renamed := "transformed_host = 'm.example.com' AND transformed_uri = '/new' AND request_transform_status = 'TransformSuccess'"
	if got := countRows(t, conn, renamed); got != 1 {
		t.Errorf("rows with renamed fields = %d, want 1", got)
	}
}

func TestImportLogFileIntoTableWithExtraColumn(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()
	createRawTable(t, conn, LogFields, "note VARCHAR")

	importFile(t, conn, "test", writeLogFile(t, sampleLines(t)))

	if got := countRows(t, conn, alignedFields+" AND note IS NULL"); got != 20 {
		t.Errorf("rows with aligned fields = %d, want 20", got)
	}
}

func TestEnsureLogTableUpgradesFloatColumns(t *testing.T) {
	conn := setupImportTest(t)
	processingTimeColumns := []string{"request_processing_time", "target_processing_time", "response_processing_time"}
	for _, column := range processingTimeColumns {
		if _, err := conn.Exec("ALTER TABLE alb_logs_test ALTER COLUMN " + column + " TYPE FLOAT"); err != nil {
			t.Fatalf("set column %s to FLOAT error = %v", column, err)
		}
	}
	importFile(t, conn, "test", writeLogFile(t, sampleLines(t)))
	want := [3]float64{0.001, 0.002, 0.001}
	if got := firstProcessingTimes(t, conn); got == want {
		t.Fatalf("FLOAT columns gave exact values %v, want rounding noise before the upgrade", got)
	}

	if err := EnsureLogTable(conn, "test"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}

	for _, column := range processingTimeColumns {
		var dataType string
		query := `SELECT data_type FROM information_schema.columns WHERE table_name = 'alb_logs_test' AND column_name = ?`
		if err := conn.QueryRow(query, column).Scan(&dataType); err != nil {
			t.Fatalf("read type of %s error = %v", column, err)
		}
		if dataType != "DOUBLE" {
			t.Errorf("type of %s = %s, want DOUBLE", column, dataType)
		}
	}
	if got := firstProcessingTimes(t, conn); got != want {
		t.Errorf("processing times = %v, want %v", got, want)
	}
	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
}

func TestLogTableName(t *testing.T) {
	tests := []struct {
		sessionName string
		want        string
		wantErr     bool
	}{
		{"t1", "alb_logs_t1", false},
		{"_1abc", "alb_logs__1abc", false},
		{strings.Repeat("a", 63), "alb_logs_" + strings.Repeat("a", 63), false},
		{"", "", true},
		{"T1", "", true},
		{"1abc", "", true},
		{"my-sess", "", true},
		{"x; DROP TABLE y", "", true},
		{strings.Repeat("a", 64), "", true},
	}
	for _, tt := range tests {
		got, err := LogTableName(tt.sessionName)
		if (err != nil) != tt.wantErr || got != tt.want {
			t.Errorf("LogTableName(%q) = %q, %v, want %q, error %v", tt.sessionName, got, err, tt.want, tt.wantErr)
		}
	}
}

func TestLogTableNameAcceptsSanitizedNames(t *testing.T) {
	for _, input := range []string{"My-Sess", "1abc", "a b; c", "ÄÖÜ", "_", strings.Repeat("9", 100)} {
		name, err := session.SanitizeSessionName(input)
		if err != nil {
			t.Fatalf("SanitizeSessionName(%q) error = %v", input, err)
		}
		if _, err := LogTableName(name); err != nil {
			t.Errorf("LogTableName(%q) for input %q error = %v", name, input, err)
		}
	}
}

func TestInvalidSessionNameIsRejected(t *testing.T) {
	conn := setupImportTest(t)
	if _, err := conn.Exec("CREATE TABLE y (x INTEGER)"); err != nil {
		t.Fatalf("create table y error = %v", err)
	}
	name := "x; DROP TABLE y; --"
	path := writeLogFile(t, sampleLines(t))

	if err := EnsureLogTable(conn, name); err == nil {
		t.Error("EnsureLogTable() error = nil, want error")
	}
	if _, err := LogCount(conn, name); err == nil {
		t.Error("LogCount() error = nil, want error")
	}
	if _, err := ImportLogFile(context.Background(), conn, name, path); err == nil {
		t.Error("ImportLogFile() error = nil, want error")
	}
	if err := DeleteLogs(conn, name); err == nil {
		t.Error("DeleteLogs() error = nil, want error")
	}
	if _, err := GetFilteredStats(context.Background(), conn, name, ""); err == nil {
		t.Error("GetFilteredStats() error = nil, want error")
	}
	if err := QueryLogs(context.Background(), conn, name, "SELECT 1", func(*sql.Rows) error { return nil }); err == nil {
		t.Error("QueryLogs() error = nil, want error")
	}

	if got := queryInt(t, conn, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'y'"); got != 1 {
		t.Errorf("tables named y = %d, want 1", got)
	}
}

func TestGetFilteredStatsFilter(t *testing.T) {
	conn := setupImportTest(t)
	lines := sampleLines(t)
	importFile(t, conn, "test", writeLogFile(t, lines))
	postLines := 0
	for _, line := range lines {
		if strings.Contains(line, `"POST `) {
			postLines++
		}
	}

	tests := []struct {
		filter string
		want   int64
	}{
		{"", int64(len(lines))},
		{"^POST ", int64(postLines)},
		{"it's", 0},
		{"' OR '1'='1", 0},
	}
	for _, tt := range tests {
		rows, err := GetFilteredStats(context.Background(), conn, "test", tt.filter)
		if err != nil {
			t.Errorf("GetFilteredStats(%q) error = %v", tt.filter, err)
			continue
		}
		var requests int64
		for _, row := range readStats(t, rows) {
			requests += row.requests
		}
		if requests != tt.want {
			t.Errorf("GetFilteredStats(%q) requests = %d, want %d", tt.filter, requests, tt.want)
		}
	}
}

func TestImportLogFileWithQuoteInPath(t *testing.T) {
	conn := setupImportTest(t)
	path := filepath.Join(t.TempDir(), "x'; CREATE TABLE pwned (x INTEGER); --.log")
	if err := os.WriteFile(path, []byte(strings.Join(sampleLines(t), "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write log file error = %v", err)
	}

	if !importFile(t, conn, "test", path) {
		t.Error("ImportLogFile() imported = false, want true")
	}

	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows = %d, want 20", got)
	}
	if got := queryInt(t, conn, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'pwned'"); got != 0 {
		t.Errorf("tables named pwned = %d, want 0", got)
	}
}

func queryLogsRow(t *testing.T, conn *sql.DB, query string, dest ...any) error {
	t.Helper()
	return QueryLogs(context.Background(), conn, "test", query, func(rows *sql.Rows) error {
		if !rows.Next() {
			return fmt.Errorf("no rows: %v", rows.Err())
		}
		return rows.Scan(dest...)
	})
}

func TestQueryLogsResolvesEveryReference(t *testing.T) {
	conn := setupImportTest(t)
	conn.SetMaxOpenConns(4)
	if err := EnsureLogTable(conn, "other"); err != nil {
		t.Fatalf("EnsureLogTable() error = %v", err)
	}
	lines := sampleLines(t)
	importFile(t, conn, "test", writeLogFile(t, lines))
	importFile(t, conn, "other", writeLogFile(t, lines[:1]))

	var first, second, other int
	var label string
	query := `SELECT (SELECT count(*) FROM alb_logs), (SELECT count(*) FROM alb_logs), 'alb_logs', (SELECT count(*) FROM alb_logs_other)`
	if err := queryLogsRow(t, conn, query, &first, &second, &label, &other); err != nil {
		t.Fatalf("QueryLogs() error = %v", err)
	}

	if first != 20 || second != 20 || label != "alb_logs" || other != 1 {
		t.Errorf("QueryLogs() = %d, %d, %q, %d, want 20, 20, %q, 1", first, second, label, other, "alb_logs")
	}
}

func TestQueryLogsViewIsReadOnly(t *testing.T) {
	conn := setupImportTest(t)
	importFile(t, conn, "test", writeLogFile(t, sampleLines(t)))
	noRows := func(*sql.Rows) error { return nil }

	for _, statement := range []string{
		"DELETE FROM alb_logs",
		"INSERT INTO alb_logs (type) VALUES ('http')",
		"UPDATE alb_logs SET type = 'x'",
		"DROP TABLE alb_logs",
	} {
		if err := QueryLogs(context.Background(), conn, "test", statement, noRows); err == nil {
			t.Errorf("QueryLogs(%q) error = nil, want error", statement)
		}
	}
	if got := countRows(t, conn, "true"); got != 20 {
		t.Errorf("rows after writes to view = %d, want 20", got)
	}

	if err := QueryLogs(context.Background(), conn, "test", "DELETE FROM alb_logs_test WHERE type = 'https'", noRows); err != nil {
		t.Fatalf("QueryLogs() delete from session table error = %v", err)
	}
	if got := countRows(t, conn, "type = 'https'"); got != 0 {
		t.Errorf("https rows after delete = %d, want 0", got)
	}
}

func TestDeleteLogsWithoutImports(t *testing.T) {
	conn := setupImportTest(t)

	if err := DeleteLogs(conn, "test"); err != nil {
		t.Fatalf("DeleteLogs() error = %v", err)
	}
}
