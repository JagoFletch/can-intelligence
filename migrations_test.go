package main

import (
	"database/sql"
	"os"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type frameSnapshot struct {
	ID        int64
	CaptureID sql.NullInt64
	Timestamp string
	Interface string
	CANID     int64
	Extended  int
	Remote    int
	Error     int
	DLC       int
	Data      []byte
}

func readFrameSnapshots(t *testing.T, db *sql.DB) []frameSnapshot {
	t.Helper()

	rows, err := db.Query(`
		SELECT id, capture_id, timestamp, interface, can_id,
		       is_extended, is_remote, is_error, dlc, data
		FROM can_frames
		ORDER BY id
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var result []frameSnapshot

	for rows.Next() {
		var f frameSnapshot
		if err := rows.Scan(
			&f.ID, &f.CaptureID, &f.Timestamp, &f.Interface,
			&f.CANID, &f.Extended, &f.Remote, &f.Error,
			&f.DLC, &f.Data,
		); err != nil {
			t.Fatal(err)
		}
		result = append(result, f)
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	return result
}

func TestMigrationV1ToV3PreservesData(t *testing.T) {
	path := os.Getenv("CAN_INTELLIGENCE_MIGRATION_TEST_DB")
	if path == "" {
		t.Skip("CAN_INTELLIGENCE_MIGRATION_TEST_DB is not set; skipping database migration test")
	}

	db, err := sql.Open(
		"sqlite3",
		path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	before := readFrameSnapshots(t, db)
	if len(before) != 4 {
		t.Fatalf("expected 4 original frames, found %d", len(before))
	}

	// Add temporary records to prove that dependent tables survive.
	result, err := db.Exec(`
		INSERT INTO can_messages
			(network_id, can_id, first_seen, last_seen, total_frames)
		VALUES (NULL, 291, 'before', 'after', 2)
	`)
	if err != nil {
		t.Fatal(err)
	}

	messageID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}

	result, err = db.Exec(`
		INSERT INTO signals
			(message_id, name, start_bit, bit_length)
		VALUES (?, 'Test signal', 0, 8)
	`, messageID)
	if err != nil {
		t.Fatal(err)
	}

	signalID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}

	_, err = db.Exec(`
		INSERT INTO observations
			(message_id, signal_id, observed_at, observation_type, value)
		VALUES (?, ?, 'test-time', 'test', '123')
	`, messageID, signalID)
	if err != nil {
		t.Fatal(err)
	}

	if err := applyMigrations(db); err != nil {
		t.Fatalf("migration failed: %v", err)
	}

	after := readFrameSnapshots(t, db)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("original CAN frames changed during migration")
	}

	var version int
	if err := db.QueryRow(
		`SELECT MAX(version) FROM schema_version`,
	).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 3 {
		t.Fatalf("expected schema version 3, found %d", version)
	}

	var assignedCaptures int
	if err := db.QueryRow(`
		SELECT COUNT(*) FROM captures
		WHERE interface = 'vcan0' AND mode = 'virtual'
		  AND network_id IS NOT NULL
	`).Scan(&assignedCaptures); err != nil {
		t.Fatal(err)
	}
	if assignedCaptures != 2 {
		t.Fatalf("expected 2 captures assigned to a network, found %d", assignedCaptures)
	}

	var signalCount, observationCount int
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM signals WHERE id = ? AND message_id = ?`,
		signalID, messageID,
	).Scan(&signalCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM observations WHERE message_id = ? AND signal_id = ?`,
		messageID, signalID,
	).Scan(&observationCount); err != nil {
		t.Fatal(err)
	}
	if signalCount != 1 || observationCount != 1 {
		t.Fatal("signal or observation relationship was not preserved")
	}

	var networkID int64
	if err := db.QueryRow(
		`SELECT id FROM networks WHERE network_key = 'virtual:vcan0'`,
	).Scan(&networkID); err != nil {
		t.Fatal(err)
	}

	// The same numeric CAN ID must be allowed in both formats.
	_, err = db.Exec(`
		INSERT INTO can_messages (network_id, can_id, is_extended)
		VALUES (?, 291, 0), (?, 291, 1)
	`, networkID, networkID)
	if err != nil {
		t.Fatalf("standard and extended CAN IDs could not coexist: %v", err)
	}

	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("SQLite integrity check failed: %s", integrity)
	}

	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	if rows.Next() {
		t.Fatal("foreign-key violation detected after migration")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	t.Log("Migrations 2 and 3 passed all preservation and integrity checks")
}

func TestInitialiseDatabaseMigratesAndIsIdempotent(t *testing.T) {
	path := os.Getenv("CAN_INTELLIGENCE_STARTUP_TEST_DB")
	if path == "" {
		t.Skip("CAN_INTELLIGENCE_STARTUP_TEST_DB is not set")
	}

	db, err := sql.Open(
		"sqlite3",
		path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	before := readFrameSnapshots(t, db)

	if err := initialiseDatabase(db); err != nil {
		t.Fatalf("first database initialisation failed: %v", err)
	}

	var version int
	if err := db.QueryRow(
		`SELECT MAX(version) FROM schema_version`,
	).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 3 {
		t.Fatalf("expected schema version 3, found %d", version)
	}

	afterFirstRun := readFrameSnapshots(t, db)
	if !reflect.DeepEqual(before, afterFirstRun) {
		t.Fatal("CAN frames changed during startup migration")
	}

	if err := initialiseDatabase(db); err != nil {
		t.Fatalf("second database initialisation failed: %v", err)
	}

	afterSecondRun := readFrameSnapshots(t, db)
	if !reflect.DeepEqual(before, afterSecondRun) {
		t.Fatal("CAN frames changed during repeated initialisation")
	}

	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("SQLite integrity check failed: %s", integrity)
	}

	t.Log("Startup migration and repeated initialisation passed")
}

// TestV3Schema verifies the new message timing and DLC statistics schema.
func TestV3Schema(t *testing.T) {
	path := os.Getenv("CAN_INTELLIGENCE_MIGRATION_TEST_DB")
	if path == "" {
		t.Skip("CAN_INTELLIGENCE_MIGRATION_TEST_DB is not set")
	}

	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for _, column := range []string{"first_seen_ns", "last_seen_ns"} {
		var count int
		err := db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('can_messages')
			WHERE name = ?
		`, column).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("can_messages is missing column %q", column)
		}
	}

	var tableCount int
	err = db.QueryRow(`
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'table' AND name = 'message_dlc_stats'
	`).Scan(&tableCount)
	if err != nil {
		t.Fatal(err)
	}
	if tableCount != 1 {
		t.Fatal("message_dlc_stats table is missing")
	}

	for _, column := range []string{
		"message_id", "dlc", "frame_count", "first_seen", "last_seen",
	} {
		var count int
		err := db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('message_dlc_stats')
			WHERE name = ?
		`, column).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("message_dlc_stats is missing column %q", column)
		}
	}

	var statsCount int
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM message_dlc_stats`,
	).Scan(&statsCount); err != nil {
		t.Fatal(err)
	}
	if statsCount != 0 {
		t.Errorf("expected empty DLC statistics table, found %d rows", statsCount)
	}
}
