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
		return fmt.Errorf("Failed to find session database path: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return fmt.Errorf("Failed to create session database directory: %v", err)
	}

	sessionDB, err = sql.Open("sqlite3", dbPath)
	if err != nil {
		return fmt.Errorf("Failed to open session database: %v", err)
	}

	if sessionDB == nil {
		return fmt.Errorf("Failed to initialize session database: sessionDB is nil")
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
		return fmt.Errorf("Failed to create sessions table: %v", err)
	}

	return nil
}

func CreateSession(name string, dbPath string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return fmt.Errorf("Invalid session name: %v", err)
	}

	tx, err := sessionDB.Begin()
	if err != nil {
		return fmt.Errorf("Failed to start transaction: %v", err)
	}
	defer tx.Rollback()

	var exists bool
	existsQuery := `SELECT EXISTS (SELECT 1 FROM sessions WHERE name = ?)`
	err = tx.QueryRow(existsQuery, sessionName).Scan(&exists)
	if err != nil {
		return fmt.Errorf("Failed to check session name: %v", err)
	}
	if exists {
		return fmt.Errorf("Session '%s' already exists. Use 'session attach %s' to switch to it", sessionName, sessionName)
	}

	inactivateSessionsQuery := `UPDATE sessions SET state = 'inactive' WHERE state = 'active'`
	_, err = tx.Exec(inactivateSessionsQuery)
	if err != nil {
		return fmt.Errorf("Failed to inactivate sessions: %v", err)
	}

	insertQuery := `INSERT INTO sessions (name, state, db_path) VALUES (?, 'active', ?)`
	_, err = tx.Exec(insertQuery, sessionName, dbPath)
	if err != nil {
		return fmt.Errorf("Failed to create session: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("Failed to create session: %v", err)
	}
	fmt.Printf("Session '%s' created successfully\n", sessionName)
	return nil
}

func AttachSession(name string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return fmt.Errorf("Invalid session name: %v", err)
	}

	tx, err := sessionDB.Begin()
	if err != nil {
		return fmt.Errorf("Failed to start transaction: %v", err)
	}
	defer tx.Rollback()

	var id int
	selectQuery := `SELECT id FROM sessions WHERE name = ?`
	err = tx.QueryRow(selectQuery, sessionName).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("Session with name '%s' not found", sessionName)
	}
	if err != nil {
		return fmt.Errorf("Failed to read session '%s': %v", sessionName, err)
	}

	inactivateSessionsQuery := `UPDATE sessions SET state = 'inactive' WHERE state = 'active'`
	if _, err := tx.Exec(inactivateSessionsQuery); err != nil {
		return fmt.Errorf("Failed to inactivate sessions: %v", err)
	}

	activateSessionQuery := `UPDATE sessions SET state = 'active' WHERE id = ?`
	if _, err := tx.Exec(activateSessionQuery, id); err != nil {
		return fmt.Errorf("Failed to activate session '%s': %v", sessionName, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("Failed to activate session '%s': %v", sessionName, err)
	}

	fmt.Printf("Attached to session: %s\n", sessionName)
	return nil
}

func GetActiveSession() (*Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	selectQuery := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions WHERE state = 'active'`
	var session Session
	row := sessionDB.QueryRow(selectQuery)
	if err := row.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath); err != nil {
		return nil, fmt.Errorf("No active session found")
	}
	return &session, nil
}

func ListSessions() ([]Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	var sessions []Session
	query := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions`
	rows, err := sessionDB.Query(query)
	if err != nil {
		return nil, fmt.Errorf("Failed to list sessions: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var session Session
		if err := rows.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath); err != nil {
			return nil, fmt.Errorf("Failed to read session data: %v", err)
		}
		sessions = append(sessions, session)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Error during rows iteration: %v", err)
	}

	return sessions, nil
}

func GetSession(name string) (*Session, error) {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return nil, fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	sessionName, err := SanitizeSessionName(name)
	if err != nil {
		return nil, fmt.Errorf("Invalid session name: %v", err)
	}

	selectQuery := `SELECT id, created_at, updated_at, name, state, db_path FROM sessions WHERE name = ?`
	var session Session
	row := sessionDB.QueryRow(selectQuery, sessionName)
	err = row.Scan(&session.ID, &session.CreatedAt, &session.UpdatedAt, &session.Name, &session.State, &session.DBPath)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("Session with name '%s' not found", sessionName)
	}
	if err != nil {
		return nil, fmt.Errorf("Failed to read session '%s': %v", sessionName, err)
	}
	return &session, nil
}

func KillSession(name string) error {
	sessionLock.Lock()
	defer sessionLock.Unlock()

	if sessionDB == nil {
		return fmt.Errorf("sessionDB is not initialized. Please call Initialize() first")
	}

	query := `DELETE FROM sessions WHERE name = ?`
	result, err := sessionDB.Exec(query, name)
	if err != nil {
		return fmt.Errorf("Failed to kill session: %v", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("Failed to kill session: %v", err)
	}
	if deleted == 0 {
		return fmt.Errorf("Session with name '%s' not found", name)
	}

	return nil
}

func Close() error {
	if sessionDB != nil {
		return sessionDB.Close()
	}
	return nil
}
