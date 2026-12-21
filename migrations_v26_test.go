package main

import (
	"testing"
)

func TestMigrationV26CorrectsPreviouslySeededMSBitrate(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	if _, err := db.Exec(`CREATE TABLE schema_version (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	if err := saveMSCANPreference(db, msCANConfirmedBitratePreference, "500000"); err != nil {
		t.Fatal(err)
	}
	if err := migrateToV26(db); err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	bitrate, err := readConfirmedMSCANBitrate(db)
	if err != nil {
		t.Fatal(err)
	}
	if bitrate != 125000 {
		t.Fatalf("confirmed MS-CAN bitrate = %d, want 125000", bitrate)
	}
	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 26 {
		t.Fatalf("schema version = %d, want 26", version)
	}
}

func TestMigrationV26PreservesAlreadyCorrectMSBitrate(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	if _, err := db.Exec(`CREATE TABLE schema_version (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	if err := saveMSCANPreference(db, msCANConfirmedBitratePreference, "125000"); err != nil {
		t.Fatal(err)
	}
	if err := migrateToV26(db); err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	bitrate, err := readConfirmedMSCANBitrate(db)
	if err != nil {
		t.Fatal(err)
	}
	if bitrate != 125000 {
		t.Fatalf("explicit MS-CAN bitrate was changed: %d", bitrate)
	}
}
