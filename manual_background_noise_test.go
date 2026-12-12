package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func completedNoiseTestSession(t *testing.T) (*App, int64) {
	t.Helper()
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	_, err := app.db.Exec(`
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, is_extended, is_remote, is_error, dlc, data)
		VALUES
			(2, 1, '2026-12-11T00:00:01Z', 'vcan0', 291, 0, 0, 0, 2, X'0100'),
			(3, 1, '2026-12-11T00:00:02Z', 'vcan0', 291, 0, 0, 0, 2, X'0300'),
			(4, 1, '2026-12-11T00:00:03Z', 'vcan0', 291, 0, 0, 0, 2, X'0300'),
			(5, 1, '2026-12-11T00:00:04Z', 'vcan0', 291, 0, 0, 0, 2, X'0100')
	`)
	if err != nil {
		t.Fatalf("insert noise selection frames: %v", err)
	}
	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", bytes.NewBufferString(`{"session_id":1}`))
	endResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(endResult, end)
	if endResult.Code != http.StatusOK {
		t.Fatalf("end session: status %d body %s", endResult.Code, endResult.Body.String())
	}
	return app, 1
}

func postNoiseSelection(t *testing.T, app *App, selection markBackgroundNoiseRequest) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(selection)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/background-noise", bytes.NewReader(body))
	res := httptest.NewRecorder()
	app.handleManualBackgroundNoise(res, req)
	return res
}

func TestManualBackgroundNoiseOnlyMarksActiveBit(t *testing.T) {
	app, sessionID := completedNoiseTestSession(t)
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: sessionID, NetworkID: 1, CANID: 291,
		StartBit: 1, BitLength: 1, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("mark active bit: status %d body %s", res.Code, res.Body.String())
	}
	var count int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("stored %d exclusions, want only the selected bit", count)
	}
	var startBit, bitLength int
	if err := app.db.QueryRow(`SELECT start_bit, bit_length FROM activity_background_noise`).Scan(&startBit, &bitLength); err != nil {
		t.Fatal(err)
	}
	if startBit != 1 || bitLength != 1 {
		t.Fatalf("stored bit selection (%d,%d), want (1,1)", startBit, bitLength)
	}
}

func TestManualBackgroundNoiseRejectsInactiveBit(t *testing.T) {
	app, sessionID := completedNoiseTestSession(t)
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: sessionID, NetworkID: 1, CANID: 291,
		StartBit: 0, BitLength: 1, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("inactive bit status = %d, want conflict; body %s", res.Code, res.Body.String())
	}
	var count int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("inactive bit created %d exclusions; want none", count)
	}
}

func TestManualBackgroundNoiseMarksOnlySelectedActiveByte(t *testing.T) {
	app, sessionID := completedNoiseTestSession(t)
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: sessionID, NetworkID: 1, CANID: 291,
		StartBit: 0, BitLength: 8, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("mark active byte: status %d body %s", res.Code, res.Body.String())
	}
	var startBit, bitLength int
	if err := app.db.QueryRow(`SELECT start_bit, bit_length FROM activity_background_noise`).Scan(&startBit, &bitLength); err != nil {
		t.Fatal(err)
	}
	if startBit != 0 || bitLength != 8 {
		t.Fatalf("stored byte selection (%d,%d), want byte 0 only", startBit, bitLength)
	}
}

func TestManualBackgroundNoiseRejectsInactiveByte(t *testing.T) {
	app, sessionID := completedNoiseTestSession(t)
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: sessionID, NetworkID: 1, CANID: 291,
		StartBit: 8, BitLength: 8, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("inactive byte status = %d, want conflict; body %s", res.Code, res.Body.String())
	}
	var count int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("inactive byte created %d exclusions; want none", count)
	}
}

func TestManualBackgroundNoiseRequiresCompletedSession(t *testing.T) {
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: 1, NetworkID: 1, CANID: 291,
		StartBit: 0, BitLength: 8, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("active session selection status = %d, want conflict; body %s", res.Code, res.Body.String())
	}
}

func TestManualBackgroundNoisePersistsAcrossActivitySessions(t *testing.T) {
	app, firstSessionID := completedNoiseTestSession(t)
	res := postNoiseSelection(t, app, markBackgroundNoiseRequest{
		SessionID: firstSessionID, NetworkID: 1, CANID: 291,
		StartBit: 1, BitLength: 1, ByteOrder: "little_endian",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("mark first-session bit: status %d body %s", res.Code, res.Body.String())
	}

	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start second session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	_, err := app.db.Exec(`
		INSERT INTO can_frames (id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data)
		VALUES
			(6,1,'2026-12-11T00:00:05Z','vcan0',291,0,0,0,2,X'0100'),
			(7,1,'2026-12-11T00:00:06Z','vcan0',291,0,0,0,2,X'0300')
	`)
	if err != nil {
		t.Fatalf("insert second-session frames: %v", err)
	}
	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", bytes.NewBufferString(`{"session_id":2}`))
	endResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(endResult, end)
	if endResult.Code != http.StatusOK {
		t.Fatalf("end second session: status %d body %s", endResult.Code, endResult.Body.String())
	}

	get := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/background-noise", nil)
	getResult := httptest.NewRecorder()
	app.handleManualBackgroundNoise(getResult, get)
	if getResult.Code != http.StatusOK {
		t.Fatalf("read persistent exclusions: status %d body %s", getResult.Code, getResult.Body.String())
	}
	var payload struct {
		BackgroundNoise []manualBackgroundNoise `json:"background_noise"`
	}
	if err := json.Unmarshal(getResult.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.BackgroundNoise) != 1 {
		t.Fatalf("got %d persistent exclusions, want exactly one", len(payload.BackgroundNoise))
	}
	item := payload.BackgroundNoise[0]
	if item.NetworkID != 1 || item.CANID != 291 || item.StartBit != 1 || item.BitLength != 1 {
		t.Fatalf("persistent exclusion changed identity: %+v", item)
	}
	if item.SessionID != firstSessionID {
		t.Fatalf("source session changed from %d to %d without re-registering", firstSessionID, item.SessionID)
	}
}

func TestBulkBackgroundNoiseDerivesMoreThan4096BitsFromSession(t *testing.T) {
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}

	// 65 distinct messages x 64 changing bits = 4,160 active bit fields.
	for message := 0; message < 65; message++ {
		canID := 1000 + message
		for frame := 0; frame < 2; frame++ {
			data := "X'0000000000000000'"
			if frame == 1 {
				data = "X'FFFFFFFFFFFFFFFF'"
			}
			query := fmt.Sprintf(`
				INSERT INTO can_frames (capture_id, timestamp, interface, can_id, is_extended, is_remote, is_error, dlc, data)
				VALUES (1, '2026-12-12T00:%02d:%02dZ', 'vcan0', %d, 0, 0, 0, 8, %s)
			`, (message*2+frame)/60, (message*2+frame)%60, canID, data)
			if _, err := app.db.Exec(query); err != nil {
				t.Fatalf("insert message %d frame %d: %v", message, frame, err)
			}
		}
	}

	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end", bytes.NewBufferString(`{"session_id":1}`))
	endResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(endResult, end)
	if endResult.Code != http.StatusOK {
		t.Fatalf("end session: status %d body %s", endResult.Code, endResult.Body.String())
	}

	// The client sends only the session ID: no selection array or 4,096-item cap.
	req := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/background-noise/bulk",
		bytes.NewBufferString(`{"session_id":1}`))
	res := httptest.NewRecorder()
	app.handleBulkManualBackgroundNoise(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("bulk session exclusion: status %d body %s", res.Code, res.Body.String())
	}

	var result struct {
		MessagesConsidered int `json:"messages_considered"`
		MessagesWithActiveBits int `json:"messages_with_active_bits"`
		ActiveBitsFound int `json:"active_bits_found"`
		Added int `json:"added"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode bulk result: %v", err)
	}
	if result.MessagesConsidered != 65 || result.MessagesWithActiveBits != 65 ||
		result.ActiveBitsFound != 4160 || result.Added != 4160 {
		t.Fatalf("unexpected session-wide result: %+v", result)
	}
	var exclusions, rawFrames int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&exclusions); err != nil {
		t.Fatal(err)
	}
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&rawFrames); err != nil {
		t.Fatal(err)
	}
	if exclusions != 4160 {
		t.Fatalf("stored %d exclusions, want 4160", exclusions)
	}
	if rawFrames != 131 {
		t.Fatalf("raw frame count = %d, want 131 retained frames (including the pre-session fixture)", rawFrames)
	}
}
