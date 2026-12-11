package main

import (
	"database/sql"
	"os"
	"path/filepath"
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

func TestMigrationV3ToV4PreservesData(t *testing.T) {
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
	if len(before) != 10 {
		t.Fatalf("expected 10 original frames, found %d", len(before))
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
	if version != 4 {
		t.Fatalf("expected schema version 4, found %d", version)
	}

	var assignedCaptures int
	if err := db.QueryRow(`
		SELECT COUNT(*) FROM captures
		WHERE interface = 'vcan0' AND mode = 'virtual'
		  AND network_id IS NOT NULL
	`).Scan(&assignedCaptures); err != nil {
		t.Fatal(err)
	}
	if assignedCaptures != 5 {
		t.Fatalf("expected 5 captures assigned to a network, found %d", assignedCaptures)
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
		VALUES (?, 2046, 0), (?, 2046, 1)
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

	t.Log("v3-to-v4 migration passed all preservation and integrity checks")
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
	if version != 18 {
		t.Fatalf("expected schema version 18, found %d", version)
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
	if statsCount != 5 {
		t.Errorf("expected 5 preserved DLC statistics rows, found %d", statsCount)
	}
}

// TestV4Schema verifies the separate bitrate sweep diagnostic tables.
func TestV4Schema(t *testing.T) {
	path := os.Getenv("CAN_INTELLIGENCE_MIGRATION_TEST_DB")
	if path == "" {
		t.Skip("CAN_INTELLIGENCE_MIGRATION_TEST_DB is not set")
	}

	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for _, table := range []string{
		"bitrate_sweeps",
		"bitrate_sweep_results",
	} {
		var count int
		if err := db.QueryRow(`
			SELECT COUNT(*) FROM sqlite_master
			WHERE type = 'table' AND name = ?
		`, table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("missing v4 table %q", table)
		}
	}

	for _, column := range []string{
		"id", "status", "started_at", "completed_at", "error",
	} {
		var count int
		if err := db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('bitrate_sweeps')
			WHERE name = ?
		`, column).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("bitrate_sweeps is missing column %q", column)
		}
	}

	for _, column := range []string{
		"id", "sweep_id", "bitrate", "started_at",
		"duration_ms", "frames_received",
		"interface_details", "statistics", "error",
	} {
		var count int
		if err := db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('bitrate_sweep_results')
			WHERE name = ?
		`, column).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("bitrate_sweep_results is missing column %q", column)
		}
	}

	var version int
	if err := db.QueryRow(
		`SELECT MAX(version) FROM schema_version`,
	).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 4 {
		t.Errorf("expected schema version 4, found %d", version)
	}
}

func TestMigrationV5CreatesAnalysisSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v5.db")

	db, err := sql.Open(
		"sqlite3",
		path+"?_foreign_keys=on&_busy_timeout=5000",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	db.SetMaxOpenConns(1)

	_, err = db.Exec(`
		CREATE TABLE schema_version (
			version INTEGER NOT NULL,
			applied_at TEXT NOT NULL
		);

		CREATE TABLE can_messages (
			id INTEGER PRIMARY KEY
		);
	`)
	if err != nil {
		t.Fatal(err)
	}

	if err := migrateToV5(db); err != nil {
		t.Fatalf("migration to version 5 failed: %v", err)
	}

	var version int
	if err := db.QueryRow(
		`SELECT MAX(version) FROM schema_version`,
	).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 5 {
		t.Fatalf("expected schema version 5, found %d", version)
	}

	for _, table := range []string{
		"signal_analysis_runs",
		"signal_analysis_message_state",
		"signal_candidates",
	} {
		var count int
		err := db.QueryRow(`
			SELECT COUNT(*)
			FROM sqlite_master
			WHERE type = 'table' AND name = ?
		`, table).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("expected table %q to exist", table)
		}
	}

	for _, index := range []string{
		"idx_signal_analysis_message_state_status",
		"idx_signal_candidates_run_message",
	} {
		var count int
		err := db.QueryRow(`
			SELECT COUNT(*)
			FROM sqlite_master
			WHERE type = 'index' AND name = ?
		`, index).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("expected index %q to exist", index)
		}
	}

	_, err = db.Exec(`INSERT INTO can_messages (id) VALUES (1)`)
	if err != nil {
		t.Fatal(err)
	}

	// Verify that the new tables accept valid linked records.
	result, err := db.Exec(`
		INSERT INTO signal_analysis_runs (status, started_at)
		VALUES ('running', '2026-11-30T12:00:00Z')
	`)
	if err != nil {
		t.Fatal(err)
	}
	runID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}

	_, err = db.Exec(`
		INSERT INTO signal_analysis_message_state (
			run_id, message_id, status, updated_at
		)
		VALUES (?, 1, 'completed', '2026-11-30T12:00:00Z')
	`, runID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = db.Exec(`
		INSERT INTO signal_candidates (
			run_id, message_id, start_bit, bit_length,
			byte_order, sample_count, unique_values,
			minimum_value, maximum_value, change_rate,
			confidence, created_at
		)
		VALUES (?, 1, 0, 8, 'little_endian', 500, 256,
			0, 255, 0.5, 0.8, '2026-11-30T12:00:00Z')
	`, runID)
	if err != nil {
		t.Fatal(err)
	}

	// Verify that deleting a run cascades to its analysis records.
	if _, err := db.Exec(
		`DELETE FROM signal_analysis_runs WHERE id = ?`,
		runID,
	); err != nil {
		t.Fatal(err)
	}

	for _, table := range []string{
		"signal_analysis_message_state",
		"signal_candidates",
	} {
		var count int
		err := db.QueryRow(
			`SELECT COUNT(*) FROM ` + table,
		).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("expected %s records to cascade-delete; found %d", table, count)
		}
	}

	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	if rows.Next() {
		t.Fatal("foreign-key violation found after migration test")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}


func TestMigrationV8CreatesSignalContextSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v8.db")
	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE signal_analysis_runs (id INTEGER PRIMARY KEY);
		CREATE TABLE can_messages (id INTEGER PRIMARY KEY);
		CREATE TABLE signal_candidates (id INTEGER PRIMARY KEY);
		CREATE TABLE training_sessions (id INTEGER PRIMARY KEY);
		CREATE TABLE training_phases (id INTEGER PRIMARY KEY);
	`)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrateToV8(db); err != nil {
		t.Fatalf("migration to version 8 failed: %v", err)
	}
	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 8 {
		t.Fatalf("expected schema version 8, got %d", version)
	}
	for _, column := range []string{
		"run_id", "candidate_id", "message_id", "context_type",
		"source_phase_id", "training_session_id", "phase_key",
		"reference_state", "sample_count", "unique_values",
		"minimum_value", "maximum_value", "change_rate", "value_counts_json",
	} {
		var count int
		if err := db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('signal_context_observations') WHERE name = ?
		`, column).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("signal_context_observations missing column %q", column)
		}
	}
}


func TestMigrationV9AddsOrderedSignalMeasurements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v9.db")
	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE signal_analysis_runs (id INTEGER PRIMARY KEY);
		CREATE TABLE can_messages (id INTEGER PRIMARY KEY);
		CREATE TABLE signal_candidates (id INTEGER PRIMARY KEY);
		CREATE TABLE training_sessions (id INTEGER PRIMARY KEY);
		CREATE TABLE training_phases (id INTEGER PRIMARY KEY);
	`)
	if err != nil { t.Fatal(err) }
	if err := migrateToV8(db); err != nil { t.Fatalf("v8 migration failed: %v", err) }
	_, err = db.Exec(`
		INSERT INTO signal_analysis_runs (id) VALUES (1);
		INSERT INTO can_messages (id) VALUES (1);
		INSERT INTO signal_candidates (id) VALUES (1);
		INSERT INTO training_sessions (id) VALUES (1);
		INSERT INTO training_phases (id) VALUES (1);
		INSERT INTO signal_context_observations (
			run_id,candidate_id,message_id,context_type,source_phase_id,
			training_session_id,phase_key,reference_state,sample_count,
			unique_values,minimum_value,maximum_value,change_rate,value_counts_json,created_at
		) VALUES (1,1,1,'training',1,1,'brake_observed_repeat_1','position_2',
			250,2,0,1,0.01,'{"0":100,"1":150}','2026-12-09T00:00:00Z');
	`)
	if err != nil { t.Fatalf("could not seed pre-migration observation: %v", err) }
	if err := migrateToV9(db); err != nil { t.Fatalf("v9 migration failed: %v", err) }
	var transitionCount int64
	var firstValue, lastValue int64
	var leading, trailing float64
	if err := db.QueryRow(`SELECT transition_count,first_value,last_value,leading_run_fraction,trailing_run_fraction FROM signal_context_observations WHERE id=1`).Scan(&transitionCount,&firstValue,&lastValue,&leading,&trailing); err != nil { t.Fatal(err) }
	if transitionCount != 0 || firstValue != 0 || lastValue != 0 || leading != 0 || trailing != 0 {
		t.Fatalf("existing observations should be preserved with neutral temporal defaults: %d %d %d %v %v",transitionCount,firstValue,lastValue,leading,trailing)
	}
	for _, column := range []string{"transition_count","first_value","last_value","leading_run_fraction","trailing_run_fraction"} {
		var count int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('signal_context_observations') WHERE name = ?`, column).Scan(&count); err != nil { t.Fatal(err) }
		if count != 1 { t.Errorf("signal_context_observations missing temporal column %q", column) }
	}
	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil { t.Fatal(err) }
	if version != 9 { t.Fatalf("expected schema version 9, got %d", version) }
}


func TestMigrationV10VersionsExistingAnalysisRuns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v10.db")
	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE signal_analysis_runs (id INTEGER PRIMARY KEY, status TEXT NOT NULL);
		INSERT INTO signal_analysis_runs (id,status) VALUES (1,'completed');
	`)
	if err != nil { t.Fatal(err) }
	if err := migrateToV10(db); err != nil { t.Fatalf("v10 migration failed: %v", err) }
	var version int
	var engineVersion int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil { t.Fatal(err) }
	if err := db.QueryRow(`SELECT engine_version FROM signal_analysis_runs WHERE id=1`).Scan(&engineVersion); err != nil { t.Fatal(err) }
	if version != 10 || engineVersion != 1 {
		t.Fatalf("unexpected migration result: schema=%d engine=%d", version, engineVersion)
	}
}


func TestMigrationV11AddsTimestampIntervalMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration-v11.db")
	db, err := sql.Open("sqlite3", path+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE signal_context_observations (
			id INTEGER PRIMARY KEY,
			transition_count INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO signal_context_observations (id, transition_count) VALUES (1, 7);
	`)
	if err != nil { t.Fatal(err) }
	if err := migrateToV11(db); err != nil { t.Fatalf("v11 migration failed: %v", err) }
	var transitionCount, intervalCount, timingValid int
	var meanInterval float64
	if err := db.QueryRow(`
		SELECT transition_count, transition_interval_count,
		       mean_transition_interval_seconds, timing_valid
		FROM signal_context_observations WHERE id=1
	`).Scan(&transitionCount, &intervalCount, &meanInterval, &timingValid); err != nil { t.Fatal(err) }
	if transitionCount != 7 || intervalCount != 0 || meanInterval != 0 || timingValid != 0 {
		t.Fatalf("existing observation was not preserved with neutral timing defaults: transitions=%d intervals=%d mean=%v valid=%d", transitionCount, intervalCount, meanInterval, timingValid)
	}
	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil { t.Fatal(err) }
	if version != 11 { t.Fatalf("expected schema version 11, got %d", version) }
}


func TestMigrationV12AddsTransitionEventHistory(t *testing.T) {
	path:=filepath.Join(t.TempDir(),"migration-v12.db")
	db,err:=sql.Open("sqlite3",path+"?_foreign_keys=on&_busy_timeout=5000")
	if err!=nil {t.Fatal(err)}
	defer db.Close()
	db.SetMaxOpenConns(1)
	_,err=db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
		CREATE TABLE signal_context_observations (
			id INTEGER PRIMARY KEY,
			transition_count INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO signal_context_observations (id,transition_count) VALUES (1,4);
	`)
	if err!=nil {t.Fatal(err)}
	if err:=migrateToV12(db);err!=nil {t.Fatalf("v12 migration failed: %v",err)}
	var count int
	var events string
	var truncated int
	if err:=db.QueryRow(`SELECT transition_count,transition_events_json,transition_events_truncated FROM signal_context_observations WHERE id=1`).Scan(&count,&events,&truncated);err!=nil {t.Fatal(err)}
	if count!=4||events!="[]"||truncated!=0 {t.Fatalf("existing evidence not preserved: %d %q %d",count,events,truncated)}
	var version int
	if err:=db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version);err!=nil {t.Fatal(err)}
	if version!=12 {t.Fatalf("expected schema version 12, got %d",version)}
}
