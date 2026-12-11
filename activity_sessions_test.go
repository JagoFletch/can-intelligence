package main

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func newActivitySessionTestApp(t *testing.T) *App {
	t.Helper()
	path := filepath.Join(t.TempDir(), "activity-sessions.db")
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if err := initialiseDatabase(db); err != nil {
		t.Fatalf("initialise test database: %v", err)
	}
	_, err = db.Exec(`
		INSERT INTO networks (id, name, interface, bitrate, description, created_at, network_type, network_key)
		VALUES (1, 'Virtual test', 'vcan0', NULL, 'test', '2026-12-11T00:00:00Z', 'virtual', 'virtual:vcan0');
		INSERT INTO captures (id, started_at, interface, mode, frame_count, network_id)
		VALUES (1, '2026-12-11T00:00:00Z', 'vcan0', 'virtual', 0, 1);
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, dlc, data)
		VALUES (1, 1, '2026-12-11T00:00:00Z', 'vcan0', 291, 1, X'00');
	`)
	if err != nil {
		t.Fatalf("insert activity session fixtures: %v", err)
	}
	capture := NewCaptureManager(db)
	capture.mu.Lock()
	capture.status = CaptureStatus{Running: true, CaptureID: 1, Interface: "vcan0"}
	capture.mu.Unlock()
	return &App{db: db, capture: capture}
}

func TestActivitySessionStartAndEndUseRawFrameBoundaries(t *testing.T) {
	app := newActivitySessionTestApp(t)

	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", startResult.Code, startResult.Body.String())
	}

	var startFrameID int64
	if err := app.db.QueryRow(`SELECT start_frame_id FROM activity_sessions WHERE status = 'active'`).Scan(&startFrameID); err != nil {
		t.Fatal(err)
	}
	if startFrameID != 2 {
		t.Fatalf("start frame boundary = %d, want 2", startFrameID)
	}

	_, err := app.db.Exec(`
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, dlc, data)
		VALUES (2, 1, '2026-12-11T00:00:01Z', 'vcan0', 291, 1, X'01')
	`)
	if err != nil {
		t.Fatal(err)
	}

	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", nil)
	endResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(endResult, end)
	if endResult.Code != http.StatusOK {
		t.Fatalf("end status = %d, body = %s", endResult.Code, endResult.Body.String())
	}

	var status string
	var endFrameID int64
	if err := app.db.QueryRow(`SELECT status, end_frame_id FROM activity_sessions WHERE id = 1`).Scan(&status, &endFrameID); err != nil {
		t.Fatal(err)
	}
	if status != "completed" || endFrameID != 2 {
		t.Fatalf("session final state = %q ending at frame %d; want completed at frame 2", status, endFrameID)
	}
	if !app.capture.getStatus().Running {
		t.Fatal("ending an activity session must not stop the continuous receiver")
	}
}

func TestActivitySessionRejectsSecondActiveSession(t *testing.T) {
	app := newActivitySessionTestApp(t)
	for attempt := 1; attempt <= 2; attempt++ {
		req := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
		res := httptest.NewRecorder()
		app.handleActivitySessionStart(res, req)
		if attempt == 1 && res.Code != http.StatusOK {
			t.Fatalf("first start status = %d, body = %s", res.Code, res.Body.String())
		}
		if attempt == 2 && res.Code != http.StatusConflict {
			t.Fatalf("second start status = %d, want conflict; body = %s", res.Code, res.Body.String())
		}
	}
}

func TestRecoverInterruptedActivitySessionsPreservesFrameBoundary(t *testing.T) {
	app := newActivitySessionTestApp(t)
	req := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	res := httptest.NewRecorder()
	app.handleActivitySessionStart(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", res.Code, res.Body.String())
	}

	_, err := app.db.Exec(`
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, dlc, data)
		VALUES (2, 1, '2026-12-11T00:00:01Z', 'vcan0', 291, 1, X'01')
	`)
	if err != nil {
		t.Fatal(err)
	}
	if err := recoverInterruptedActivitySessions(app.db); err != nil {
		t.Fatalf("recover interrupted activity sessions: %v", err)
	}

	var status string
	var endFrameID int64
	if err := app.db.QueryRow(`SELECT status, end_frame_id FROM activity_sessions WHERE id = 1`).Scan(&status, &endFrameID); err != nil {
		t.Fatal(err)
	}
	if status != "interrupted" || endFrameID != 2 {
		t.Fatalf("recovered session = %q ending at frame %d; want interrupted at frame 2", status, endFrameID)
	}
}
