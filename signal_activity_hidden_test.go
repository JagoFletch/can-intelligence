package main

import (
	"database/sql"
	"testing"
)

func TestMigrateToV13CreatesIndependentHiddenSignalStore(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE schema_version (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	if err := migrateToV13(db); err != nil {
		t.Fatalf("migration failed: %v", err)
	}

	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 13 {
		t.Fatalf("schema version = %d, want 13", version)
	}

	const insert = `INSERT INTO signal_activity_hidden
		(network_id, can_id, is_extended, start_bit, bit_length, byte_order, hidden_at)
		VALUES (1, 291, 0, 4, 1, 'little_endian', '2026-12-10T12:00:00Z')`
	if _, err := db.Exec(insert); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(insert); err == nil {
		t.Fatal("duplicate hidden signal identity should be rejected")
	}

	var hiddenCount, frameTableCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM signal_activity_hidden`).Scan(&hiddenCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='can_frames'`).Scan(&frameTableCount); err != nil {
		t.Fatal(err)
	}
	if hiddenCount != 1 {
		t.Fatalf("hidden signal rows = %d, want 1", hiddenCount)
	}
	if frameTableCount != 0 {
		t.Fatal("hidden signal migration must not create or alter CAN frame storage")
	}
}
