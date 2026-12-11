package main

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
	var networkID int64
	if err := db.QueryRow(`SELECT id FROM networks WHERE network_key = 'virtual:vcan0'`).Scan(&networkID); err != nil {
		t.Fatalf("find seeded virtual network: %v", err)
	}
	_, err = db.Exec(`
		INSERT INTO captures (id, started_at, interface, mode, frame_count, network_id)
		VALUES (1, '2026-12-11T00:00:00Z', 'vcan0', 'virtual', 0, ?);
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, dlc, data)
		VALUES (1, 1, '2026-12-11T00:00:00Z', 'vcan0', 291, 1, X'00');
	`, networkID)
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

	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", strings.NewReader(`{"session_id":1}`))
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

func TestActivitySessionEndRequiresExactActiveSessionID(t *testing.T) {
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", startResult.Code, startResult.Body.String())
	}

	wrongID := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", strings.NewReader(`{"session_id":999}`))
	wrongResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(wrongResult, wrongID)
	if wrongResult.Code != http.StatusConflict {
		t.Fatalf("wrong session end status = %d, want conflict; body = %s", wrongResult.Code, wrongResult.Body.String())
	}

	var activeCount int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_sessions WHERE status='active'`).Scan(&activeCount); err != nil {
		t.Fatal(err)
	}
	if activeCount != 1 {
		t.Fatalf("active session count after mismatched end = %d, want 1", activeCount)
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
