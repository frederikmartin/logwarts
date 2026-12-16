package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"regexp"
	"runtime"
	"strings"

	_ "github.com/duckdb/duckdb-go/v2"
)

func Connect(dbPath string) (*sql.DB, error) {
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		return nil, fmt.Errorf("Failed to connect to duckdb: %v", err)
	}
	err = configure(db, runtime.NumCPU())
	if err != nil {
		return nil, fmt.Errorf("Failed to config duckdb: %v", err)
	}
	return db, nil
}

func configure(db *sql.DB, threads int) error {
	query := fmt.Sprintf("SET threads=%d;", threads)
	_, err := db.Exec(query)
	if err != nil {
		return fmt.Errorf("Failed to set threads: %v", err)
	}
	return nil
}

const importsTableQuery = `
	CREATE TABLE IF NOT EXISTS logwarts_imports (
		session VARCHAR NOT NULL,
		file_hash VARCHAR NOT NULL,
		file_path VARCHAR NOT NULL,
		row_count BIGINT NOT NULL,
		imported_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
		PRIMARY KEY (session, file_hash)
	);
`

var sessionNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

func LogTableName(sessionName string) (string, error) {
	if !sessionNamePattern.MatchString(sessionName) {
		return "", fmt.Errorf("Invalid session name '%s'", sessionName)
	}
	return "alb_logs_" + sessionName, nil
}

func LogCount(db *sql.DB, sessionName string) (int64, error) {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return 0, err
	}

	var exists bool
	existsQuery := `SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = ?)`
	if err := db.QueryRow(existsQuery, tableName).Scan(&exists); err != nil {
		return 0, fmt.Errorf("Failed to check log table: %v", err)
	}
	if !exists {
		return 0, nil
	}

	var count int64
	if err := db.QueryRow(fmt.Sprintf(`SELECT count(*) FROM %s`, tableName)).Scan(&count); err != nil {
		return 0, fmt.Errorf("Failed to count logs: %v", err)
	}
	return count, nil
}

type Field struct {
	Name string
	Type string
}

var LogFields = []Field{
	{"type", "VARCHAR"},
	{"time", "TIMESTAMP"},
	{"elb", "VARCHAR"},
	{"client", "VARCHAR"},
	{"target", "VARCHAR"},
	{"request_processing_time", "DOUBLE"},
	{"target_processing_time", "DOUBLE"},
	{"response_processing_time", "DOUBLE"},
	{"elb_status_code", "INTEGER"},
	{"target_status_code", "VARCHAR"},
	{"received_bytes", "BIGINT"},
	{"sent_bytes", "BIGINT"},
	{"request", "VARCHAR"},
	{"user_agent", "VARCHAR"},
	{"ssl_cipher", "VARCHAR"},
	{"ssl_protocol", "VARCHAR"},
	{"target_group_arn", "VARCHAR"},
	{"trace_id", "VARCHAR"},
	{"domain_name", "VARCHAR"},
	{"chosen_cert_arn", "VARCHAR"},
	{"matched_rule_priority", "VARCHAR"},
	{"request_creation_time", "TIMESTAMP"},
	{"actions_executed", "VARCHAR"},
	{"redirect_url", "VARCHAR"},
	{"error_reason", "VARCHAR"},
	{"target_port_list", "VARCHAR"},
	{"target_status_code_list", "VARCHAR"},
	{"classification", "VARCHAR"},
	{"classification_reason", "VARCHAR"},
	{"conn_trace_id", "VARCHAR"},
	{"transformed_host", "VARCHAR"},
	{"transformed_uri", "VARCHAR"},
	{"request_transform_status", "VARCHAR"},
	{"ip_address", "VARCHAR"},
	{"target_error_code", "VARCHAR"},
	{"elb_error_code", "VARCHAR"},
}

var legacyColumnNames = []struct {
	old string
	new string
}{
	{"unkown_field_1", "transformed_host"},
	{"unkown_field_2", "transformed_uri"},
	{"unkown_field_3", "request_transform_status"},
}

func logFieldNames() string {
	names := make([]string, len(LogFields))
	for i, field := range LogFields {
		names[i] = field.Name
	}
	return strings.Join(names, ", ")
}

func logFieldTypes() string {
	types := make([]string, len(LogFields))
	for i, field := range LogFields {
		types[i] = fmt.Sprintf("'%s': '%s'", field.Name, field.Type)
	}
	return strings.Join(types, ", ")
}

func EnsureLogTable(db *sql.DB, sessionName string) error {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return err
	}

	columns := make([]string, len(LogFields))
	for i, field := range LogFields {
		columns[i] = field.Name + " " + field.Type
	}
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (%s)`, tableName, strings.Join(columns, ", "))
	if _, err := db.Exec(query); err != nil {
		return fmt.Errorf("Failed to create log table: %v", err)
	}

	return upgradeLogTable(db, tableName)
}

func tableColumnTypes(db *sql.DB, tableName string) (map[string]string, error) {
	rows, err := db.Query(`SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ?`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns := make(map[string]string)
	for rows.Next() {
		var name, dataType string
		if err := rows.Scan(&name, &dataType); err != nil {
			return nil, err
		}
		columns[name] = dataType
	}
	return columns, rows.Err()
}

func upgradeLogTable(db *sql.DB, tableName string) error {
	columns, err := tableColumnTypes(db, tableName)
	if err != nil {
		return fmt.Errorf("Failed to read columns of log table: %v", err)
	}

	for _, rename := range legacyColumnNames {
		dataType, hasOld := columns[rename.old]
		if _, hasNew := columns[rename.new]; !hasOld || hasNew {
			continue
		}
		query := fmt.Sprintf(`ALTER TABLE %s RENAME COLUMN %s TO %s`, tableName, rename.old, rename.new)
		if _, err := db.Exec(query); err != nil {
			return fmt.Errorf("Failed to rename column %s to %s: %v", rename.old, rename.new, err)
		}
		delete(columns, rename.old)
		columns[rename.new] = dataType
	}

	for _, field := range LogFields {
		dataType, exists := columns[field.Name]
		var query string
		switch {
		case !exists:
			query = fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, tableName, field.Name, field.Type)
		case dataType == "FLOAT" && field.Type == "DOUBLE":
			query = fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s TYPE DOUBLE USING round(%s::DOUBLE, 3)`, tableName, field.Name, field.Name)
		default:
			continue
		}
		if _, err := db.Exec(query); err != nil {
			return fmt.Errorf("Failed to upgrade column %s: %v", field.Name, err)
		}
	}
	return nil
}

func hashFile(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

type ImportResult struct {
	Imported     bool
	Rows         int64
	InvalidLines int64
}

func lastRejectScan(ctx context.Context, tx *sql.Tx) (int64, error) {
	var exists bool
	existsQuery := `SELECT count(*) > 0 FROM duckdb_tables() WHERE temporary AND table_name = 'reject_errors'`
	if err := tx.QueryRowContext(ctx, existsQuery).Scan(&exists); err != nil || !exists {
		return 0, err
	}

	var scanID int64
	err := tx.QueryRowContext(ctx, `SELECT coalesce(max(scan_id), 0) FROM reject_errors`).Scan(&scanID)
	return scanID, err
}

func ImportLogFile(ctx context.Context, db *sql.DB, sessionName, logFilePath string) (ImportResult, error) {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return ImportResult{}, err
	}

	fileHash, err := hashFile(logFilePath)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to read log file: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to start transaction: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, importsTableQuery); err != nil {
		return ImportResult{}, fmt.Errorf("Failed to create imports table: %v", err)
	}

	var exists bool
	existsQuery := `SELECT EXISTS (SELECT 1 FROM logwarts_imports WHERE session = ? AND file_hash = ?)`
	err = tx.QueryRowContext(ctx, existsQuery, sessionName, fileHash).Scan(&exists)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to check imported files: %v", err)
	}
	if exists {
		return ImportResult{}, nil
	}

	lastScan, err := lastRejectScan(ctx, tx)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to read rejected lines: %v", err)
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (%s)
		SELECT * FROM read_csv(?,
			columns = {%s},
			delim = ' ',
			header = false,
			quote = '"',
			escape = '"',
			nullstr = '-',
			allow_quoted_nulls = true,
			null_padding = true,
			ignore_errors = true,
			auto_detect = false,
			strict_mode = false,
			store_rejects = true
		)
	`, tableName, logFieldNames(), logFieldTypes())
	result, err := tx.ExecContext(ctx, query, logFilePath)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to import log file: %v", err)
	}
	rowCount, err := result.RowsAffected()
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to count imported rows: %v", err)
	}

	var invalidLines int64
	rejectsQuery := `SELECT count(DISTINCT line) FROM reject_errors WHERE scan_id > ?`
	if err := tx.QueryRowContext(ctx, rejectsQuery, lastScan).Scan(&invalidLines); err != nil {
		return ImportResult{}, fmt.Errorf("Failed to count invalid lines: %v", err)
	}

	insertQuery := `INSERT INTO logwarts_imports (session, file_hash, file_path, row_count) VALUES (?, ?, ?, ?)`
	_, err = tx.ExecContext(ctx, insertQuery, sessionName, fileHash, logFilePath, rowCount)
	if err != nil {
		return ImportResult{}, fmt.Errorf("Failed to record imported file: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return ImportResult{}, fmt.Errorf("Failed to import log file: %v", err)
	}
	return ImportResult{Imported: true, Rows: rowCount, InvalidLines: invalidLines}, nil
}

func QueryLogs(ctx context.Context, db *sql.DB, sessionName, query string, handle func(*sql.Rows) error) error {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("Failed to open connection: %v", err)
	}
	defer conn.Close()

	view := fmt.Sprintf(`CREATE OR REPLACE TEMP VIEW alb_logs AS SELECT * FROM %s`, tableName)
	if _, err := conn.ExecContext(ctx, view); err != nil {
		return fmt.Errorf("Failed to create alb_logs view: %v", err)
	}

	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()

	return handle(rows)
}

func DeleteLogs(db *sql.DB, sessionName string) error {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return err
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	query := fmt.Sprintf(`DROP TABLE IF EXISTS %s;`, tableName)
	if _, err := tx.Exec(query); err != nil {
		return err
	}

	if _, err := tx.Exec(importsTableQuery); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM logwarts_imports WHERE session = ?`, sessionName); err != nil {
		return err
	}

	return tx.Commit()
}

func GetFilteredStats(ctx context.Context, db *sql.DB, sessionName, filter string) (*sql.Rows, error) {
	tableName, err := LogTableName(sessionName)
	if err != nil {
		return nil, err
	}

	query := fmt.Sprintf(`
	SELECT
		DATE_TRUNC('minute', time) AS minute,
		COUNT(*) AS requests,
		COUNT(*) FILTER (WHERE target_processing_time < 0) AS no_target_response,
		MIN(target_processing_time) FILTER (WHERE target_processing_time >= 0) AS min_response_time,
		MAX(target_processing_time) FILTER (WHERE target_processing_time >= 0) AS max_response_time,
		AVG(target_processing_time) FILTER (WHERE target_processing_time >= 0) AS avg_response_time
	FROM
		%s
	WHERE REGEXP_MATCHES(request, ?)
	GROUP BY
		minute
	ORDER BY
		minute;
	`, tableName)

	return db.QueryContext(ctx, query, filter)
}
