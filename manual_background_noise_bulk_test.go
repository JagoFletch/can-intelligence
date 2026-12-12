package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBulkBackgroundNoiseMarksOnlyActiveBitsDuringLiveSession(t *testing.T) {
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	_, err := app.db.Exec(`
		INSERT INTO can_frames (id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data)
		VALUES
			(2,1,'2026-12-12T10:00:01Z','vcan0',291,0,0,0,1,X'00'),
			(3,1,'2026-12-12T10:00:02Z','vcan0',291,0,0,0,1,X'02'),
			(4,1,'2026-12-12T10:00:03Z','vcan0',291,0,0,0,1,X'00')
	`)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{
		"session_id":1,
		"selections":[
			{"network_id":1,"can_id":291,"extended":false,"start_bit":1,"bit_length":1,"byte_order":"little_endian"},
			{"network_id":1,"can_id":291,"extended":false,"start_bit":0,"bit_length":1,"byte_order":"little_endian"}
		]
	}`)
	req := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/background-noise/bulk", bytes.NewReader(body))
	res := httptest.NewRecorder()
	app.handleBulkManualBackgroundNoise(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("bulk exclusion: status %d body %s", res.Code, res.Body.String())
	}
	var payload struct {
		Added int `json:"added"`
		ActiveBitsFound int `json:"active_bits_found"`
		MessagesConsidered int `json:"messages_considered"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Added != 1 || payload.ActiveBitsFound != 1 || payload.MessagesConsidered != 1 {
		t.Fatalf("bulk result added=%d active_bits_found=%d messages_considered=%d; want 1, 1 and 1", payload.Added, payload.ActiveBitsFound, payload.MessagesConsidered)
	}
	var startBit, bitLength int
	if err := app.db.QueryRow(`SELECT start_bit,bit_length FROM activity_background_noise`).Scan(&startBit,&bitLength); err != nil {
		t.Fatal(err)
	}
	if startBit != 1 || bitLength != 1 {
		t.Fatalf("stored exclusion (%d,%d); want individual bit 1", startBit, bitLength)
	}
	var status string
	if err := app.db.QueryRow(`SELECT status FROM activity_sessions WHERE id=1`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "active" || !app.capture.getStatus().Running {
		t.Fatalf("bulk exclusion changed live capture/session state: status=%s receiver=%v", status, app.capture.getStatus().Running)
	}
}

func TestResetAllBackgroundNoisePreservesRawFramesAndSessions(t *testing.T) {
	app := newActivitySessionTestApp(t)
		start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
		startResult := httptest.NewRecorder()
		app.handleActivitySessionStart(startResult, start)
		if startResult.Code != http.StatusOK {
			t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
		}
	_, err := app.db.Exec(`
		INSERT INTO activity_background_noise
			(network_id,can_id,is_extended,start_bit,bit_length,byte_order,marked_at,source_session_id)
		VALUES
			(1,291,0,0,1,'little_endian','2026-12-12T10:00:00Z',1),
			(1,291,0,1,1,'little_endian','2026-12-12T10:00:01Z',1)
	`)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodDelete, "/api/activity-sessions/background-noise", bytes.NewBufferString(`{"all":true}`))
	res := httptest.NewRecorder()
	app.handleManualBackgroundNoise(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("reset exclusions: status %d body %s", res.Code, res.Body.String())
	}
	var exclusions, frames, sessions int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&exclusions); err != nil {
		t.Fatal(err)
	}
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&frames); err != nil {
		t.Fatal(err)
	}
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_sessions`).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	if exclusions != 0 || frames != 1 || sessions != 1 {
		t.Fatalf("reset result exclusions=%d frames=%d sessions=%d; want 0,1,1", exclusions, frames, sessions)
	}
}
