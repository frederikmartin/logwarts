package db

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"runtime"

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

func LogCount(db *sql.DB, sessionName string) (int64, error) {
	tableName := fmt.Sprintf("alb_logs_%s", sessionName)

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

var processingTimeColumns = []string{
	"request_processing_time",
	"target_processing_time",
	"response_processing_time",
}

func EnsureLogTable(db *sql.DB, sessionName string) error {
	tableName := fmt.Sprintf("alb_logs_%s", sessionName)

	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			type VARCHAR,
			time TIMESTAMP,
			elb VARCHAR,
			client VARCHAR,
			target VARCHAR,
			request_processing_time DOUBLE,
			target_processing_time DOUBLE,
			response_processing_time DOUBLE,
			elb_status_code INTEGER,
			target_status_code VARCHAR,
			received_bytes BIGINT,
			sent_bytes BIGINT,
			request VARCHAR,
			user_agent VARCHAR,
			ssl_cipher VARCHAR,
			ssl_protocol VARCHAR,
			target_group_arn VARCHAR,
			trace_id VARCHAR,
			domain_name VARCHAR,
			chosen_cert_arn VARCHAR,
			matched_rule_priority VARCHAR,
			request_creation_time TIMESTAMP,
			actions_executed VARCHAR,
			redirect_url VARCHAR,
			error_reason VARCHAR,
			target_port_list VARCHAR,
			target_status_code_list VARCHAR,
			classification VARCHAR,
			classification_reason VARCHAR,
			conn_trace_id VARCHAR,
			transformed_host VARCHAR,
			transformed_uri VARCHAR,
			request_transform_status VARCHAR,
		);
	`, tableName)
	_, err := db.Exec(query)
	if err != nil {
		return fmt.Errorf("Failed to create log table: %v", err)
	}

	return upgradeProcessingTimeColumns(db, tableName)
}

func upgradeProcessingTimeColumns(db *sql.DB, tableName string) error {
	typeQuery := `SELECT data_type FROM information_schema.columns WHERE table_name = ? AND column_name = ?`
	for _, column := range processingTimeColumns {
		var dataType string
		if err := db.QueryRow(typeQuery, tableName, column).Scan(&dataType); err != nil {
			return fmt.Errorf("Failed to read type of column %s: %v", column, err)
		}
		if dataType != "FLOAT" {
			continue
		}

		query := fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s TYPE DOUBLE USING round(%s::DOUBLE, 3)`, tableName, column, column)
		if _, err := db.Exec(query); err != nil {
			return fmt.Errorf("Failed to change column %s to DOUBLE: %v", column, err)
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

func ImportLogFile(db *sql.DB, sessionName, logFilePath string) (bool, error) {
	fileHash, err := hashFile(logFilePath)
	if err != nil {
		return false, fmt.Errorf("Failed to read log file: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		return false, fmt.Errorf("Failed to start transaction: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.Exec(importsTableQuery); err != nil {
		return false, fmt.Errorf("Failed to create imports table: %v", err)
	}

	var exists bool
	existsQuery := `SELECT EXISTS (SELECT 1 FROM logwarts_imports WHERE session = ? AND file_hash = ?)`
	err = tx.QueryRow(existsQuery, sessionName, fileHash).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("Failed to check imported files: %v", err)
	}
	if exists {
		return false, nil
	}

	tableName := fmt.Sprintf("alb_logs_%s", sessionName)
	query := fmt.Sprintf(`
		COPY %s FROM '%s' (
			DELIMITER ' ',
			HEADER FALSE,
			QUOTE '"',
			ESCAPE '"',
			NULL '-',
			ALLOW_QUOTED_NULLS TRUE,
			NULL_PADDING TRUE,
			IGNORE_ERRORS TRUE,
			AUTO_DETECT FALSE,
			STRICT_MODE FALSE
		);
	`, tableName, logFilePath)
	result, err := tx.Exec(query)
	if err != nil {
		return false, fmt.Errorf("Failed to import log file: %v", err)
	}
	rowCount, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("Failed to count imported rows: %v", err)
	}

	insertQuery := `INSERT INTO logwarts_imports (session, file_hash, file_path, row_count) VALUES (?, ?, ?, ?)`
	_, err = tx.Exec(insertQuery, sessionName, fileHash, logFilePath, rowCount)
	if err != nil {
		return false, fmt.Errorf("Failed to record imported file: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("Failed to import log file: %v", err)
	}
	return true, nil
}

func ExecuteQuery(db *sql.DB, query string) (*sql.Rows, error) {
	return db.Query(query)
}

func DeleteLogs(db *sql.DB, sessionName string) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	tableName := fmt.Sprintf("alb_logs_%s", sessionName)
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

func GetFilteredStats(db *sql.DB, sessionName, filter string) (*sql.Rows, error) {
	tableName := fmt.Sprintf("alb_logs_%s", sessionName)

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
	WHERE REGEXP_MATCHES(request, '%s')
	GROUP BY
		minute
	ORDER BY
		minute;
	`, tableName, filter)

	return db.Query(query)
}
