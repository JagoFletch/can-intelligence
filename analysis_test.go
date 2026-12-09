package main

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func newAnalysisTestDatabases(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "analysis.db")
	dsn := path + "?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if err := initialiseDatabase(db); err != nil {
		db.Close()
		t.Fatalf("initialise analysis test database: %v", err)
	}
	reader, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_busy_timeout=5000&_query_only=1")
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	reader.SetMaxOpenConns(1)
	if err := reader.Ping(); err != nil {
		reader.Close()
		db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		reader.Close()
		db.Close()
	})
	return db, reader
}

func TestProcessMessageStoresCandidatesAndProgress(t *testing.T) {
	db, reader := newAnalysisTestDatabases(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)

	_, err := db.Exec(`
		INSERT INTO networks
			(id, name, interface, created_at, network_type, network_key)
		VALUES (2, 'Test network', 'vcan0', ?, 'virtual', 'virtual:test')
	`, now)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		INSERT INTO captures
			(id, started_at, interface, mode, network_id)
		VALUES (1, ?, 'vcan0', 'virtual', 2)
	`, now)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		INSERT INTO can_messages
			(id, network_id, can_id, is_extended, total_frames)
		VALUES (1, 2, 291, 0, 120)
	`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		INSERT INTO message_dlc_stats
			(message_id, dlc, frame_count)
		VALUES (1, 2, 120)
	`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120; i++ {
		_, err = db.Exec(`
			INSERT INTO can_frames
				(capture_id, timestamp, interface, can_id, is_extended,
				 is_remote, is_error, dlc, data)
			VALUES (1, ?, 'vcan0', 291, 0, 0, 0, 2, ?)
		`, now, []byte{byte(i), 0xAA})
		if err != nil {
			t.Fatal(err)
		}
	}
	var maxFrameID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM can_frames`).Scan(&maxFrameID); err != nil {
		t.Fatal(err)
	}
	result, err := db.Exec(`
		INSERT INTO signal_analysis_runs
			(status, started_at, max_frame_id, total_messages)
		VALUES ('running', ?, ?, 1)
	`, now, maxFrameID)
	if err != nil {
		t.Fatal(err)
	}
	runID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		INSERT INTO signal_analysis_message_state
			(run_id, message_id, status, updated_at)
		VALUES (?, 1, 'pending', ?)
	`, runID, now)
	if err != nil {
		t.Fatal(err)
	}

	manager := NewSignalAnalysisManager(db, reader)
	if err := manager.processMessage(runID, 1); err != nil {
		t.Fatalf("process message: %v", err)
	}

	var state string
	var frameCount int
	if err := db.QueryRow(`
		SELECT status, frame_count FROM signal_analysis_message_state
		WHERE run_id = ? AND message_id = 1
	`, runID).Scan(&state, &frameCount); err != nil {
		t.Fatal(err)
	}
	if state != "completed" || frameCount != 120 {
		t.Fatalf("unexpected message state: status=%s frames=%d", state, frameCount)
	}

	var candidateCount int
	if err := db.QueryRow(`
		SELECT COUNT(*) FROM signal_candidates WHERE run_id = ? AND message_id = 1
	`, runID).Scan(&candidateCount); err != nil {
		t.Fatal(err)
	}
	if candidateCount == 0 {
		t.Fatal("expected changing payload fields to produce signal candidates")
	}

	var processed int
	if err := db.QueryRow(`
		SELECT processed_messages FROM signal_analysis_runs WHERE id = ?
	`, runID).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed != 1 {
		t.Fatalf("processed_messages = %d, want 1", processed)
	}
}

func TestAnalysisStatusReturnsLatestRun(t *testing.T) {
	db, reader := newAnalysisTestDatabases(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := db.Exec(`
		INSERT INTO signal_analysis_runs
			(status, started_at, max_frame_id, total_messages, processed_messages)
		VALUES ('completed', ?, 100, 4, 2)
	`, now)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewSignalAnalysisManager(db, reader)
	status, err := manager.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Status != "completed" || status.TotalMessages != 4 ||
		status.ProcessedMessages != 2 || status.Progress != 50 {
		t.Fatalf("unexpected analysis status: %+v", status)
	}
}

func TestAnalysisCandidateLimitIsBounded(t *testing.T) {
	db, reader := newAnalysisTestDatabases(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`
		INSERT INTO networks (id, name, created_at) VALUES (2, 'Test', ?)
	`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO can_messages (id, network_id, can_id, is_extended)
		VALUES (1, 2, 291, 0)
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO signal_analysis_runs (id, status, started_at, max_frame_id, total_messages)
		VALUES (1, 'completed', ?, 0, 1)
	`, now); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_, err := db.Exec(`
			INSERT INTO signal_candidates
				(run_id, message_id, start_bit, bit_length, byte_order,
				 sample_count, unique_values, minimum_value, maximum_value,
				 change_rate, confidence, created_at)
			VALUES (1, 1, ?, 8, 'unsigned', 100, 2, 0, 255, 0.5, 0.5, ?)
		`, i*8, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	manager := NewSignalAnalysisManager(db, reader)
	candidates, err := manager.Candidates(2)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 {
		t.Fatalf("got %d candidates, want 2", len(candidates))
	}
	if candidates[0].CANID != "0x123" || candidates[0].NetworkName != "Test" {
		t.Fatalf("unexpected candidate details: %+v", candidates[0])
	}
}


func TestAnalysisStartRecordsCurrentEngineVersion(t *testing.T) {
	db, reader := newAnalysisTestDatabases(t)
	manager := NewSignalAnalysisManager(db, reader)
	runID, err := manager.Start()
	if err != nil { t.Fatalf("start analysis: %v", err) }
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var status string
		if err := db.QueryRow(`SELECT status FROM signal_analysis_runs WHERE id = ?`, runID).Scan(&status); err != nil { t.Fatal(err) }
		if status == "completed" { break }
		time.Sleep(10 * time.Millisecond)
	}
	var status string
	var engineVersion int
	if err := db.QueryRow(`SELECT status,engine_version FROM signal_analysis_runs WHERE id = ?`, runID).Scan(&status,&engineVersion); err != nil { t.Fatal(err) }
	if status != "completed" || engineVersion != currentSignalAnalysisEngineVersion {
		t.Fatalf("unexpected analysis run: status=%s engine_version=%d",status,engineVersion)
	}
}


func TestResumeDoesNotContinueInterruptedOlderEngineRun(t *testing.T) {
	db, reader := newAnalysisTestDatabases(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := db.Exec(`
		INSERT INTO signal_analysis_runs (status,started_at,max_frame_id,total_messages,engine_version)
		VALUES ('running',?,0,0,1)
	`,now)
	if err != nil { t.Fatal(err) }
	runID, err := result.LastInsertId()
	if err != nil { t.Fatal(err) }
	manager := NewSignalAnalysisManager(db, reader)
	if err := manager.Resume(); err != nil { t.Fatalf("resume stale analysis: %v",err) }
	var status, message string
	if err := db.QueryRow(`SELECT status,error FROM signal_analysis_runs WHERE id=?`,runID).Scan(&status,&message); err != nil { t.Fatal(err) }
	if status != "failed" || message != "Superseded by a newer signal analysis engine" {
		t.Fatalf("stale run was not safely superseded: status=%s error=%s",status,message)
	}
}
