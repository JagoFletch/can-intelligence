package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRawActivityMeasuresBytesAndBitsWithoutInterpretation(t *testing.T) {
	app := newActivitySessionTestApp(t)

	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", startResult.Code, startResult.Body.String())
	}

	_, err := app.db.Exec(`
		INSERT INTO can_frames (id, capture_id, timestamp, interface, can_id, is_extended, is_remote, is_error, dlc, data)
		VALUES
			(2, 1, '2026-12-11T00:00:01Z', 'vcan0', 291, 0, 0, 0, 1, X'01'),
			(3, 1, '2026-12-11T00:00:02Z', 'vcan0', 291, 0, 0, 0, 1, X'03'),
			(4, 1, '2026-12-11T00:00:03Z', 'vcan0', 291, 0, 0, 0, 1, X'03'),
			(5, 1, '2026-12-11T00:00:04Z', 'vcan0', 291, 0, 1, 0, 1, X'FF'),
			(6, 1, '2026-12-11T00:00:05Z', 'vcan0', 292, 0, 0, 1, 1, X'FF')
	`)
	if err != nil {
		t.Fatalf("insert raw activity frames: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/activity?session_id=1", nil)
	res := httptest.NewRecorder()
	app.handleRawActivity(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("activity status = %d, body = %s", res.Code, res.Body.String())
	}

	var payload struct {
		Messages []rawActivityMessage `json:"messages"`
		FrameCount int64 `json:"frame_count"`
		MeasurementOnly bool `json:"measurement_only"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode activity response: %v", err)
	}
	if payload.FrameCount != 3 || len(payload.Messages) != 1 {
		t.Fatalf("measured %d frames across %d messages; want 3 frames and 1 message", payload.FrameCount, len(payload.Messages))
	}
	if !payload.MeasurementOnly {
		t.Fatal("response should explicitly identify measurements as non-interpretive")
	}
	message := payload.Messages[0]
	if message.CANID != 291 || message.Frames != 3 || len(message.Bytes) != 1 {
		t.Fatalf("unexpected message measurements: %+v", message)
	}
	byteZero := message.Bytes[0]
	if byteZero.Samples != 3 || byteZero.UniqueValues != 2 || byteZero.Changes != 1 ||
		byteZero.FirstValue != 1 || byteZero.LastValue != 3 || byteZero.Minimum != 1 || byteZero.Maximum != 3 {
		t.Fatalf("unexpected byte measurements: %+v", byteZero)
	}
	if len(byteZero.Bits) != 8 {
		t.Fatalf("got %d bit measurements, want 8", len(byteZero.Bits))
	}
	if byteZero.Bits[0].Transitions != 0 || byteZero.Bits[1].Transitions != 1 ||
		byteZero.Bits[1].ZeroCount != 1 || byteZero.Bits[1].OneCount != 2 {
		t.Fatalf("unexpected bit measurements: bit0=%+v bit1=%+v", byteZero.Bits[0], byteZero.Bits[1])
	}
	if app.capture.getStatus().Running != true {
		t.Fatal("reading activity measurements must not stop the continuous receiver")
	}
	_ = fmt.Sprintf("%d", payload.FrameCount)
}
