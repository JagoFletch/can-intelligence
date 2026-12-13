package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestLiveGridHidesStableFieldsInRegularMessagesAndCanRestoreThem(t *testing.T) {
	app := newActivitySessionTestApp(t)
	_, err := app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-11T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
	if err != nil { t.Fatal(err) }
	started := httptest.NewRecorder()
	app.handleActivitySessionStart(started, httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil))
	if started.Code != http.StatusOK { t.Fatalf("start: %d %s", started.Code, started.Body.String()) }
	var payload struct { Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` } `json:"session"` }
	if err := json.Unmarshal(started.Body.Bytes(), &payload); err != nil { t.Fatal(err) }
	sessionID := payload.Session.ID

	cursor := payload.Session.StartFrameID - 1
	read := func() (int, *httptest.ResponseRecorder, []gridStat, int64) {
		response := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/grid?session_id="+strconv.FormatInt(sessionID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10), nil)
		app.handleActivityGrid(response, req)
		var result struct { NextFrameID int64 `json:"next_frame_id"`; Messages []gridStat `json:"messages"` }
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil { t.Fatal(err) }
		return response.Code, response, result.Messages, result.NextFrameID
	}

	// First poll establishes the cursor while the session is still quiet.
	code, response, messages, next := read()
	if code != http.StatusOK || len(messages) != 0 { t.Fatalf("initial poll: status=%d messages=%+v body=%s", code, messages, response.Body.String()) }
	cursor = next

	// These frames arrive after the last browser poll. The filter action itself
	// must process them before evaluating the repeating-message criteria.
	values := make([]string, 0, 8)
	for i := 0; i < 8; i++ {
		seconds := i / 2
		millis := 100 + (i%2)*500
		value := "01"
		if i%2 == 1 { value = "03" }
		values = append(values, fmt.Sprintf("(%d,1,'2026-12-11T00:00:%02d.%03dZ','vcan0',291,0,0,0,1,X'%s')", 2+i, seconds, millis, value))
	}
	if _, err = app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES " + strings.Join(values, ",")); err != nil { t.Fatal(err) }

	hide := httptest.NewRecorder()
	body := "{\"session_id\":" + strconv.FormatInt(sessionID,10) + ",\"action\":\"hide_regular\"}"
	app.handleActivityGridFilter(hide, httptest.NewRequest(http.MethodPost, "/api/activity-sessions/grid/filter", strings.NewReader(body)))
	if hide.Code != http.StatusOK { t.Fatalf("hide regular: %d %s", hide.Code, hide.Body.String()) }
	var filterResult struct { HiddenCount int `json:"hidden_count"`; Boundary int64 `json:"boundary_frame_id"` }
	if err := json.Unmarshal(hide.Body.Bytes(), &filterResult); err != nil { t.Fatal(err) }
	if filterResult.HiddenCount != 7 { t.Fatalf("hidden_count=%d, want 7 stable bits; body=%s", filterResult.HiddenCount, hide.Body.String()) }

	code, response, messages, next = read()
	if code != http.StatusOK || len(messages) != 1 { t.Fatalf("field-level filtering should keep the CAN ID visible: status=%d messages=%+v body=%s", code, messages, response.Body.String()) }
	cursor = next

	detail := httptest.NewRecorder()
	detailReq := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/grid/message?session_id="+strconv.FormatInt(sessionID,10)+"&can_id=291&extended=0", nil)
	app.handleActivityGridMessage(detail, detailReq)
	var detailPayload struct { Filters []activityGridFieldFilter `json:"field_filters"` }
	if err := json.Unmarshal(detail.Body.Bytes(), &detailPayload); err != nil { t.Fatal(err) }
	if len(detailPayload.Filters) != 7 { t.Fatalf("repeating filter should hide seven stable bits in the variable byte, got %+v", detailPayload.Filters) }
	for _, filter := range detailPayload.Filters {
		if filter.BitLength != 1 || filter.StartBit == 1 || filter.Status != "hidden" { t.Fatalf("only stable bits should be hidden; changing bit 1 must remain visible: %+v", detailPayload.Filters) }
	}

	restore := httptest.NewRecorder()
	body = "{\"session_id\":" + strconv.FormatInt(sessionID,10) + ",\"action\":\"restore\"}"
	app.handleActivityGridFilter(restore, httptest.NewRequest(http.MethodPost, "/api/activity-sessions/grid/filter", strings.NewReader(body)))
	if restore.Code != http.StatusOK { t.Fatalf("restore: %d %s", restore.Code, restore.Body.String()) }
	code, response, messages, _ = read()
	if code != http.StatusOK || len(messages) != 1 { t.Fatalf("unhide should retain the CAN ID: status=%d messages=%+v body=%s", code, messages, response.Body.String()) }
	if messages[0].Frames != 8 || !messages[0].Regular { t.Fatalf("restored stats do not include all pre-filter frames: %+v", messages[0]) }
	detail = httptest.NewRecorder()
	app.handleActivityGridMessage(detail, detailReq)
	detailPayload = struct { Filters []activityGridFieldFilter `json:"field_filters"` }{}
	if err := json.Unmarshal(detail.Body.Bytes(), &detailPayload); err != nil { t.Fatal(err) }
	if len(detailPayload.Filters) != 7 { t.Fatalf("restore lost field filter history: %+v", detailPayload.Filters) }
	for _, filter := range detailPayload.Filters { if filter.Status != "unhidden" { t.Fatalf("restore did not unhide all fields: %+v", detailPayload.Filters) } }

	var rawCount int
	if err := app.db.QueryRow("SELECT COUNT(*) FROM can_frames").Scan(&rawCount); err != nil { t.Fatal(err) }
	if rawCount != 9 { t.Fatalf("raw frames=%d, want 9 retained", rawCount) }
}
