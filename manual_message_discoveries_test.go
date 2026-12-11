package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func completedManualDiscoverySession(t *testing.T) *App {
	t.Helper()
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	_, err := app.db.Exec(`INSERT INTO can_frames
		(id, capture_id, timestamp, interface, can_id, is_extended, is_remote, is_error, dlc, data)
		VALUES (2, 1, '2026-12-11T00:00:01Z', 'vcan0', 291, 0, 0, 0, 1, X'01')`)
	if err != nil {
		t.Fatalf("insert discovery evidence: %v", err)
	}
	end := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/end",bytes.NewBufferString(`{"session_id":1}`))
	endResult := httptest.NewRecorder()
	app.handleActivitySessionEnd(endResult, end)
	if endResult.Code != http.StatusOK {
		t.Fatalf("end session: status %d body %s", endResult.Code, endResult.Body.String())
	}
	return app
}

func postManualMessageDiscovery(t *testing.T, app *App, request saveManualMessageDiscoveryRequest) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/discoveries/manual-messages", bytes.NewReader(body))
	res := httptest.NewRecorder()
	app.handleManualMessageDiscoveries(res, req)
	return res
}

func TestManualMessageDiscoveryCanBeNamedAndCategorised(t *testing.T) {
	app := completedManualDiscoverySession(t)
	request := saveManualMessageDiscoveryRequest{
		SessionID: 1, NetworkID: 1, CANID: 291,
		Name: "Test message", Category: "Body", Description: "Manually identified during testing",
	}
	res := postManualMessageDiscovery(t, app, request)
	if res.Code != http.StatusOK {
		t.Fatalf("save discovery: status %d body %s", res.Code, res.Body.String())
	}
	var saved struct {
		Discovery manualMessageDiscovery `json:"discovery"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Discovery.Name != request.Name || saved.Discovery.Category != request.Category ||
		saved.Discovery.CANID != request.CANID || saved.Discovery.SourceSessionID != request.SessionID {
		t.Fatalf("unexpected saved discovery: %+v", saved.Discovery)
	}

	request.Name = "Updated message name"
	request.Category = "Lighting"
	res = postManualMessageDiscovery(t, app, request)
	if res.Code != http.StatusOK {
		t.Fatalf("update discovery: status %d body %s", res.Code, res.Body.String())
	}
	var count int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM manual_message_discoveries`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("updating the same message created %d records, want one", count)
	}
	var name, category string
	if err := app.db.QueryRow(`SELECT name, category FROM manual_message_discoveries WHERE network_id=1 AND can_id=291 AND is_extended=0`).Scan(&name, &category); err != nil {
		t.Fatal(err)
	}
	if name != request.Name || category != request.Category {
		t.Fatalf("updated discovery = %q / %q, want %q / %q", name, category, request.Name, request.Category)
	}
}

func TestManualMessageDiscoveryRejectsMessageNotObservedInSession(t *testing.T) {
	app := completedManualDiscoverySession(t)
	res := postManualMessageDiscovery(t, app, saveManualMessageDiscoveryRequest{
		SessionID: 1, NetworkID: 1, CANID: 292,
		Name: "Not observed", Category: "Other",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("unobserved message status = %d, want conflict; body %s", res.Code, res.Body.String())
	}
	var count int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM manual_message_discoveries`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("unobserved message created %d discoveries", count)
	}
}

func TestManualMessageDiscoveryRequiresCompletedSession(t *testing.T) {
	app := newActivitySessionTestApp(t)
	start := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil)
	startResult := httptest.NewRecorder()
	app.handleActivitySessionStart(startResult, start)
	if startResult.Code != http.StatusOK {
		t.Fatalf("start session: status %d body %s", startResult.Code, startResult.Body.String())
	}
	res := postManualMessageDiscovery(t, app, saveManualMessageDiscoveryRequest{
		SessionID: 1, NetworkID: 1, CANID: 291, Name: "Test", Category: "Other",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("active session discovery status = %d, want conflict; body %s", res.Code, res.Body.String())
	}
}
