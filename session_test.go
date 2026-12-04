package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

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

func TestSessionHandlersRequirePOST(t *testing.T) {
	app := &App{capture: NewCaptureManager(nil)}

	tests := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"start", app.handleSessionStart},
		{"stop", app.handleSessionStop},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/", nil)
			test.handler(recorder, request)
			if recorder.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want %d", recorder.Code, http.StatusMethodNotAllowed)
			}
		})
	}
}
