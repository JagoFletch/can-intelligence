package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func newDatabaseHandlerTestDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)

	schema := `
	PRAGMA foreign_keys = ON;

	CREATE TABLE networks (
		id INTEGER PRIMARY KEY,
		name TEXT NOT NULL,
		interface TEXT,
		bitrate INTEGER,
		description TEXT,
		created_at TEXT NOT NULL
	);

	CREATE TABLE captures (
		id INTEGER PRIMARY KEY,
		started_at TEXT NOT NULL,
		ended_at TEXT,
		interface TEXT NOT NULL,
		bitrate INTEGER,
		mode TEXT NOT NULL,
		description TEXT,
		frame_count INTEGER NOT NULL DEFAULT 0,
		network_id INTEGER
	);

	CREATE TABLE can_frames (
		id INTEGER PRIMARY KEY,
		capture_id INTEGER,
		timestamp TEXT NOT NULL,
		interface TEXT NOT NULL,
		can_id INTEGER NOT NULL,
		is_extended INTEGER NOT NULL DEFAULT 0,
		is_remote INTEGER NOT NULL DEFAULT 0,
		is_error INTEGER NOT NULL DEFAULT 0,
		dlc INTEGER NOT NULL,
		data BLOB NOT NULL
	);

	CREATE TABLE can_messages (
		id INTEGER PRIMARY KEY,
		network_id INTEGER,
		can_id INTEGER NOT NULL,
		is_extended INTEGER NOT NULL DEFAULT 0,
		first_seen TEXT,
		last_seen TEXT,
		total_frames INTEGER NOT NULL DEFAULT 0,
		average_frequency REAL,
		description TEXT,
		confidence REAL NOT NULL DEFAULT 0
	);

	CREATE TABLE message_dlc_stats (
		id INTEGER PRIMARY KEY,
		message_id INTEGER NOT NULL,
		dlc INTEGER NOT NULL,
		frame_count INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE signals (
		id INTEGER PRIMARY KEY,
		message_id INTEGER NOT NULL
	);

	CREATE TABLE observations (
		id INTEGER PRIMARY KEY,
		message_id INTEGER,
		signal_id INTEGER
	);

	INSERT INTO networks
		(id, name, interface, bitrate, created_at)
	VALUES
		(1, 'Virtual CAN software test', 'vcan0', NULL, '2026-11-28');

	INSERT INTO captures
		(id, started_at, ended_at, interface, bitrate, mode, frame_count, network_id)
	VALUES
		(1, '2026-11-28T13:00:00Z', '2026-11-28T13:01:00Z',
		 'vcan0', NULL, 'virtual', 1, 1);

	INSERT INTO can_frames
		(id, capture_id, timestamp, interface, can_id, is_extended,
		 is_remote, is_error, dlc, data)
	VALUES
		(1, 1, '2026-11-28T13:00:01Z', 'vcan0',
		 291, 0, 0, 0, 4, X'AABBCCDD');

	INSERT INTO can_messages
		(id, network_id, can_id, is_extended, first_seen, last_seen,
		 total_frames, description, confidence)
	VALUES
		(1, 1, 291, 0, '2026-11-28T13:00:01Z',
		 '2026-11-28T13:00:01Z', 1, '', 0);

	INSERT INTO message_dlc_stats (id, message_id, dlc, frame_count)
	VALUES (1, 1, 4, 1);

	INSERT INTO signals (id, message_id) VALUES (1, 1);
	INSERT INTO observations (id, message_id, signal_id) VALUES (1, 1, 1);
	`

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		t.Fatalf("cannot create database handler test schema: %v", err)
	}

	t.Cleanup(func() {
		db.Close()
	})

	return db
}

func TestDatabaseSummaryHandler(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/database/summary", nil)

	app.handleDatabaseSummary(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var result databaseSummary
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if result.Frames != 1 || result.Captures != 1 ||
		result.Networks != 1 || result.Messages != 1 ||
		result.Signals != 1 || result.Observations != 1 {
		t.Fatalf("unexpected database summary: %+v", result)
	}
}

func TestDatabaseCapturesHandler(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/database/captures", nil)

	app.handleDatabaseCaptures(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var result struct {
		Captures []databaseCapture `json:"captures"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if len(result.Captures) != 1 {
		t.Fatalf("expected 1 capture, got %d", len(result.Captures))
	}

	capture := result.Captures[0]
	if capture.ID != 1 || capture.Interface != "vcan0" ||
		capture.NetworkName != "Virtual CAN software test" ||
		capture.FrameCount != 1 || capture.EndedAt == "" {
		t.Fatalf("unexpected capture record: %+v", capture)
	}

	if capture.Bitrate != nil {
		t.Fatalf("expected NULL bitrate, got %d", *capture.Bitrate)
	}
}

func TestDatabaseFramesHandler(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/database/frames?limit=10", nil)

	app.handleDatabaseFrames(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var result struct {
		Frames []databaseFrame `json:"frames"`
		Limit  int             `json:"limit"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if result.Limit != 10 || len(result.Frames) != 1 {
		t.Fatalf("unexpected frame response: limit=%d frames=%d", result.Limit, len(result.Frames))
	}

	frame := result.Frames[0]
	if frame.CANID != "0x123" || frame.Format != "Standard" ||
		frame.DLC != 4 || frame.Data != "aabbccdd" ||
		frame.Interface != "vcan0" || frame.CaptureID != 1 {
		t.Fatalf("unexpected stored frame: %+v", frame)
	}
}

func TestDiscoveredMessagesHandler(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/discoveries/messages", nil)

	app.handleDiscoveredMessages(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var result struct {
		Messages []discoveredMessage `json:"messages"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if len(result.Messages) != 1 {
		t.Fatalf("expected 1 discovered message, got %d", len(result.Messages))
	}

	message := result.Messages[0]
	if message.CANID != "0x123" || message.Format != "Standard" ||
		message.NetworkName != "Virtual CAN software test" ||
		message.Interface != "vcan0" || message.TotalFrames != 1 ||
		message.SignalCount != 1 {
		t.Fatalf("unexpected discovered message: %+v", message)
	}

	if len(message.DLCStats) != 1 ||
		message.DLCStats[0].DLC != 4 ||
		message.DLCStats[0].FrameCount != 1 {
		t.Fatalf("unexpected DLC statistics: %+v", message.DLCStats)
	}
}

func TestDatabaseHandlersRejectInvalidRequests(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	t.Run("summary rejects POST", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/api/database/summary", nil)

		app.handleDatabaseSummary(recorder, request)

		if recorder.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected status 405, got %d", recorder.Code)
		}
	})

	t.Run("frames rejects invalid limit", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/database/frames?limit=201", nil)

		app.handleDatabaseFrames(recorder, request)

		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", recorder.Code)
		}
	})

	t.Run("frames rejects non-numeric limit", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/database/frames?limit=abc", nil)

		app.handleDatabaseFrames(recorder, request)

		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", recorder.Code)
		}
	})
}

func TestDiscoveredMessagesLimitCountsDistinctMessages(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)
	app := &App{db: db}

	for i := 2; i <= 502; i++ {
		_, err := db.Exec(`
			INSERT INTO can_messages
				(id, network_id, can_id, is_extended, total_frames, confidence)
			VALUES (?, 1, ?, 0, 10, 0)
		`, i, i)
		if err != nil {
			t.Fatalf("cannot insert test message %d: %v", i, err)
		}
	}

	// The first message has two DLC records. Both must be returned,
	// without reducing the number of distinct messages in the result.
	_, err := db.Exec(`
		INSERT INTO message_dlc_stats (id, message_id, dlc, frame_count)
		VALUES (1001, 2, 4, 5), (1002, 2, 8, 5)
	`)
	if err != nil {
		t.Fatal(err)
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/discoveries/messages", nil)

	app.handleDiscoveredMessages(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var result struct {
		Messages []discoveredMessage `json:"messages"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if len(result.Messages) != 500 {
		t.Fatalf("expected 500 distinct messages, got %d", len(result.Messages))
	}

	if result.Messages[0].ID != 2 {
		t.Fatalf("expected first message to have ID 2, got %d", result.Messages[0].ID)
	}

	if len(result.Messages[0].DLCStats) != 2 {
		t.Fatalf("expected both DLC records for first message, got %+v", result.Messages[0].DLCStats)
	}
}
