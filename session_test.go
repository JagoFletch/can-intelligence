package main

import (
	"strings"
	"testing"
)

func TestRecoverInterruptedCapturesReconcilesFrameCount(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	_, err := db.Exec(`
		INSERT INTO captures (id,started_at,interface,mode,frame_count,network_id)
		VALUES (2,'2026-12-01T10:00:00Z','can0','listen-only',99,1);
		INSERT INTO can_frames (id,capture_id,timestamp,interface,can_id,dlc,data)
		VALUES
			(2,2,'2026-12-01T10:00:01Z','can0',291,1,X'01'),
			(3,2,'2026-12-01T10:00:02Z','can0',291,1,X'02');
	`)
	if err != nil {
		t.Fatalf("insert interrupted capture frames: %v", err)
	}
	if err := recoverInterruptedCaptures(db); err != nil {
		t.Fatalf("recover interrupted captures: %v", err)
	}
	var frameCount int64
	if err := db.QueryRow(`SELECT frame_count FROM captures WHERE id=2`).Scan(&frameCount); err != nil {
		t.Fatal(err)
	}
	if frameCount != 2 {
		t.Fatalf("recovered frame_count = %d, want 2 persisted raw frames", frameCount)
	}
}

func TestRecoverInterruptedCaptures(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)

	_, err := db.Exec(`
		INSERT INTO captures
			(id, started_at, ended_at, interface, bitrate, mode, description, frame_count, network_id)
		VALUES
			(2, '2026-12-01T10:00:00Z', NULL, 'can0', 125000,
			 'listen-only', 'Ford Transit HS-CAN', 42, 1)
	`)
	if err != nil {
		t.Fatalf("cannot insert interrupted capture fixture: %v", err)
	}

	if err := recoverInterruptedCaptures(db); err != nil {
		t.Fatalf("recoverInterruptedCaptures() error = %v", err)
	}

	var endedAt, description string
	if err := db.QueryRow(
		`SELECT ended_at, description FROM captures WHERE id = 2`,
	).Scan(&endedAt, &description); err != nil {
		t.Fatalf("cannot read recovered capture: %v", err)
	}
	if endedAt == "" {
		t.Fatal("interrupted capture should receive an end time")
	}
	if !strings.Contains(description, interruptedCaptureMarker) {
		t.Fatalf("description %q does not identify the interrupted session", description)
	}

	// Recovery must be safe to run repeatedly and must not duplicate its marker.
	if err := recoverInterruptedCaptures(db); err != nil {
		t.Fatalf("second recovery call failed: %v", err)
	}
	var repeatedDescription string
	if err := db.QueryRow(
		`SELECT description FROM captures WHERE id = 2`,
	).Scan(&repeatedDescription); err != nil {
		t.Fatal(err)
	}
	if strings.Count(repeatedDescription, interruptedCaptureMarker) != 1 {
		t.Fatalf("interruption marker was duplicated: %q", repeatedDescription)
	}

	// A previously finalised capture must remain untouched.
	var completedEndedAt string
	if err := db.QueryRow(
		`SELECT ended_at FROM captures WHERE id = 1`,
	).Scan(&completedEndedAt); err != nil {
		t.Fatal(err)
	}
	if completedEndedAt != "2026-11-28T13:01:00Z" {
		t.Fatalf("completed capture end time changed: %q", completedEndedAt)
	}
}

