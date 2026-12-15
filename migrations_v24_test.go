package main

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestMigrationV24AllowsOneActiveSessionPerNetwork(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v24.db")
	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE activity_sessions (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			status TEXT NOT NULL
		);
		CREATE UNIQUE INDEX idx_activity_sessions_one_active
			ON activity_sessions(status) WHERE status = 'active';
		INSERT INTO activity_sessions(network_id,status) VALUES (1,'completed');
		INSERT INTO activity_sessions(network_id,status) VALUES (1,'active');
	`)
	if err != nil {
		t.Fatal(err)
	}

	if err := migrateToV24(db); err != nil {
		t.Fatalf("migration to version 24 failed: %v", err)
	}

	// An active session on a second network must now be allowed.
	if _, err := db.Exec(`INSERT INTO activity_sessions(network_id,status) VALUES (2,'active')`); err != nil {
		t.Fatalf("active session on a second network was rejected: %v", err)
	}
	// A second active session on the same network must still be rejected.
	if _, err := db.Exec(`INSERT INTO activity_sessions(network_id,status) VALUES (1,'active')`); err == nil {
		t.Fatal("second active session on the same network was accepted")
	}

	var preserved int
	if err := db.QueryRow(`SELECT COUNT(*) FROM activity_sessions WHERE status='completed'`).Scan(&preserved); err != nil {
		t.Fatal(err)
	}
	if preserved != 1 {
		t.Fatalf("historical completed sessions preserved = %d, want 1", preserved)
	}

	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 24 {
		t.Fatalf("schema version = %d, want 24", version)
	}
}
