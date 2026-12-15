package session

import "testing"

func initTestSessions(t *testing.T) {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	if err := Init(); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { Close() })
}

func createTestSession(t *testing.T, name, dbPath string) {
	t.Helper()
	if err := CreateSession(name, dbPath); err != nil {
		t.Fatalf("CreateSession(%q) error = %v", name, err)
	}
}

func assertActiveSession(t *testing.T, want string) {
	t.Helper()
	active, err := GetActiveSession()
	if err != nil {
		t.Fatalf("GetActiveSession() error = %v", err)
	}
	if active.Name != want {
		t.Errorf("active session = %q, want %q", active.Name, want)
	}
}

func TestCreateSessionWithExistingNameKeepsActiveSession(t *testing.T) {
	initTestSessions(t)
	createTestSession(t, "first", "/data/first.duckdb")
	createTestSession(t, "second", "/data/second.duckdb")

	if err := CreateSession("First", "/data/other.duckdb"); err == nil {
		t.Fatal("CreateSession() error = nil, want error")
	}

	assertActiveSession(t, "second")
	sess, err := GetSession("first")
	if err != nil {
		t.Fatalf("GetSession() error = %v", err)
	}
	if sess.DBPath != "/data/first.duckdb" {
		t.Errorf("DBPath = %q, want %q", sess.DBPath, "/data/first.duckdb")
	}
}

func TestCreateSessionWithInvalidNameKeepsActiveSession(t *testing.T) {
	initTestSessions(t)
	createTestSession(t, "first", "/data/first.duckdb")

	if err := CreateSession("", "/data/other.duckdb"); err == nil {
		t.Fatal("CreateSession() error = nil, want error")
	}

	assertActiveSession(t, "first")
}

func TestGetSessionUsesSanitizedName(t *testing.T) {
	initTestSessions(t)
	createTestSession(t, "My-Sess", "/data/logwarts.duckdb")

	sess, err := GetSession("My-Sess")
	if err != nil {
		t.Fatalf("GetSession() error = %v", err)
	}
	if sess.Name != "my_sess" || sess.DBPath != "/data/logwarts.duckdb" {
		t.Errorf("GetSession() = {Name: %q, DBPath: %q}, want {Name: %q, DBPath: %q}", sess.Name, sess.DBPath, "my_sess", "/data/logwarts.duckdb")
	}
}

func TestGetSessionNotFound(t *testing.T) {
	initTestSessions(t)

	if _, err := GetSession("missing"); err == nil {
		t.Error("GetSession() error = nil, want error")
	}
}

func TestKillSessionKeepsOtherSessions(t *testing.T) {
	initTestSessions(t)
	createTestSession(t, "first", "/data/first.duckdb")
	createTestSession(t, "second", "/data/second.duckdb")

	if err := KillSession("first"); err != nil {
		t.Fatalf("KillSession() error = %v", err)
	}

	if _, err := GetSession("first"); err == nil {
		t.Error("GetSession(\"first\") error = nil, want error")
	}
	assertActiveSession(t, "second")
}

func TestKillSessionNotFound(t *testing.T) {
	initTestSessions(t)

	if err := KillSession("missing"); err == nil {
		t.Error("KillSession() error = nil, want error")
	}
}
