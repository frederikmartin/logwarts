package session

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

var (
	sessionDB   *sql.DB
	sessionLock sync.Mutex
)

var errNotInitialized = errors.New("session database is not initialized, call session.Init first")

type Session struct {
	ID        int
	CreatedAt time.Time
	UpdatedAt time.Time
	Name      string
	State     string
	DBPath    string
}

func DBPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(configDir, "logwarts", "sessions.db"), nil
}

func Init() error {
	dbPath, err := DBPath()
	if err != nil {
		return fmt.Errorf("failed to find session database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return fmt.Errorf("failed to create session database directory: %w", err)
	}

	sessionDB, err = sql.Open("sqlite3", dbPath)
	if err != nil {
		return fmt.Errorf("failed to open session database: %w", err)
	}

	createTableQuery := `
	CREATE TABLE IF NOT EXISTS sessions (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		name TEXT UNIQUE NOT NULL,
		state TEXT NOT NULL,
		db_path TEXT NOT NULL
	);
	CREATE TRIGGER IF NOT EXISTS update_sessions_updated_at
		AFTER UPDATE ON sessions
		FOR EACH ROW
		BEGIN
			UPDATE sessions SET updated_at = CURRENT_TIMESTAMP WHERE id = OLD.id;
	END;`
	_, err = sessionDB.Exec(createTableQuery)
	if err != nil {
		return fmt.Errorf("failed to create sessions table: %w", err)
	}

	return nil
}

func CreateSession(name string, dbPath string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return errNotInitialized
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return fmt.Errorf("invalid session name: %w", err)
	}

	tx, err := sessionDB.Begin()
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback()

	var exists bool
	existsQuery := `SELECT EXISTS (SELECT 1 FROM sessions WHERE name = ?)`
	err = tx.QueryRow(existsQuery, sessionName).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check session name: %w", err)
	}
	if exists {
		return fmt.Errorf("session '%s' already exists, use 'session attach %s' to switch to it", sessionName, sessionName)
	}

	inactivateSessionsQuery := `UPDATE sessions SET state = 'inactive' WHERE state = 'active'`
	_, err = tx.Exec(inactivateSessionsQuery)
	if err != nil {
		return fmt.Errorf("failed to inactivate sessions: %w", err)
	}

	insertQuery := `INSERT INTO sessions (name, state, db_path) VALUES (?, 'active', ?)`
	_, err = tx.Exec(insertQuery, sessionName, dbPath)
	if err != nil {
		return fmt.Errorf("failed to create session: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to create session: %w", err)
	}
	fmt.Printf("Session '%s' created successfully\n", sessionName)
	return nil
}

func AttachSession(name string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return errNotInitialized
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return fmt.Errorf("invalid session name: %w", err)
	}

	tx, err := sessionDB.Begin()
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback()

	var id int
	selectQuery := `SELECT id FROM sessions WHERE name = ?`
	err = tx.QueryRow(selectQuery, sessionName).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("session with name '%s' not found", sessionName)
	}
	if err != nil {
		return fmt.Errorf("failed to read session '%s': %w", sessionName, err)
	}

	inactivateSessionsQuery := `UPDATE sessions SET state = 'inactive' WHERE state = 'active'`
	if _, err := tx.Exec(inactivateSessionsQuery); err != nil {
		return fmt.Errorf("failed to inactivate sessions: %w", err)
	}

	activateSessionQuery := `UPDATE sessions SET state = 'active' WHERE id = ?`
	if _, err := tx.Exec(activateSessionQuery, id); err != nil {
		return fmt.Errorf("failed to activate session '%s': %w", sessionName, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to activate session '%s': %w", sessionName, err)
	}

	fmt.Printf("Attached to session: %s\n", sessionName)
	return nil
}

func GetActiveSession() (*Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, errNotInitialized
	}

	selectQuery := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions WHERE state = 'active'`
	var session Session
	row := sessionDB.QueryRow(selectQuery)
	if err := row.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath); err != nil {
		return nil, fmt.Errorf("no active session found")
	}
	return &session, nil
}

func ListSessions() ([]Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, errNotInitialized
	}

	var sessions []Session
	query := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions`
	rows, err := sessionDB.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to list sessions: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var session Session
		if err := rows.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath); err != nil {
			return nil, fmt.Errorf("failed to read session data: %w", err)
		}
		sessions = append(sessions, session)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error during rows iteration: %w", err)
	}

	return sessions, nil
}

func GetSession(name string) (*Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, errNotInitialized
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return nil, fmt.Errorf("invalid session name: %w", err)
	}

	selectQuery := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions WHERE name = ?`
	var session Session
	row := sessionDB.QueryRow(selectQuery, sessionName)
	err = row.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("session with name '%s' not found", sessionName)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read session '%s': %w", sessionName, err)
	}
	return &session, nil
}

func KillSession(name string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return errNotInitialized
	}

	query := `DELETE FROM sessions WHERE name = ?`
	result, err := sessionDB.Exec(query, name)
	if err != nil {
		return fmt.Errorf("failed to kill session: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to kill session: %w", err)
	}
	if deleted == 0 {
		return fmt.Errorf("session with name '%s' not found", name)
	}

	return nil
}

func Close() error {
	if sessionDB != nil {
		return sessionDB.Close()
	}
	return nil
}
