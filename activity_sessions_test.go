package main

import (
	"database/sql"
	"encoding/json"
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
	capture.statuses["vcan0"] = CaptureStatus{Running: true, CaptureID: 1, Interface: "vcan0"}
	capture.mu.Unlock()
	return &App{db: db, capture: capture}
}


func TestResetActivityWindowHidesEarlierFramesAndKeepsData(t *testing.T) {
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
			(3,1,'2026-12-12T10:00:02Z','vcan0',291,0,0,0,1,X'01')
	`)
	if err != nil { t.Fatal(err) }

	reset := httptest.NewRequest(http.MethodPost, "/api/activity-sessions/activity/reset", strings.NewReader(`{"session_id":1}`))
	resetResult := httptest.NewRecorder()
	app.handleResetActivityWindow(resetResult, reset)
	if resetResult.Code != http.StatusOK {
		t.Fatalf("reset activity: status %d body %s", resetResult.Code, resetResult.Body.String())
	}
	var originalStart, activityStart int64
	var status string
	if err := app.db.QueryRow(`SELECT start_frame_id, activity_start_frame_id, status FROM activity_sessions WHERE id=1`).Scan(&originalStart, &activityStart, &status); err != nil { t.Fatal(err) }
	if originalStart != 2 || activityStart != 4 || status != "active" {
		t.Fatalf("session boundaries/state = original %d activity %d status %s; want 2, 4, active", originalStart, activityStart, status)
	}
	var exclusions int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_background_noise`).Scan(&exclusions); err != nil { t.Fatal(err) }
	if exclusions != 0 { t.Fatalf("reset created %d persistent exclusions; want 0", exclusions) }

	_, err = app.db.Exec(`INSERT INTO can_frames (id,capture_id,timestamp,interface,can_id,dlc,data) VALUES (4,1,'2026-12-12T10:00:03Z','vcan0',291,1,X'02')`)
	if err != nil { t.Fatal(err) }
	activityReq := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/activity?session_id=1", nil)
	activityRes := httptest.NewRecorder()
	app.handleRawActivity(activityRes, activityReq)
	if activityRes.Code != http.StatusOK { t.Fatalf("read reset activity: status %d body %s", activityRes.Code, activityRes.Body.String()) }
	var payload struct {
		FrameCount int64 `json:"frame_count"`
		Messages []rawActivityMessage `json:"messages"`
	}
	if err := json.Unmarshal(activityRes.Body.Bytes(), &payload); err != nil { t.Fatal(err) }
	if payload.FrameCount != 1 || len(payload.Messages) != 1 || payload.Messages[0].CANID != 291 {
		t.Fatalf("post-reset activity frames=%d messages=%d; want one new frame/message", payload.FrameCount, len(payload.Messages))
	}
}

func TestBaselineHidesUnchangedTrafficAndShowsControlChangesAndNewMessages(t *testing.T) {
	app:=newActivitySessionTestApp(t)
	start:=httptest.NewRecorder()
	app.handleActivitySessionStart(start,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
	if start.Code!=http.StatusOK{t.Fatalf("start: %d %s",start.Code,start.Body.String())}
	_,err:=app.db.Exec(`INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,dlc,data) VALUES
		(2,1,'2026-12-12T10:00:01Z','vcan0',291,1,X'00'),
		(3,1,'2026-12-12T10:00:02Z','vcan0',291,1,X'01')`)
	if err!=nil{t.Fatal(err)}
	reset:=httptest.NewRecorder()
	app.handleResetActivityWindow(reset,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/activity/reset",strings.NewReader(`{"session_id":1}`)))
	if reset.Code!=http.StatusOK{t.Fatalf("baseline: %d %s",reset.Code,reset.Body.String())}
	_,err=app.db.Exec(`INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,dlc,data) VALUES
		(4,1,'2026-12-12T10:00:03Z','vcan0',291,1,X'01')`)
	if err!=nil{t.Fatal(err)}
	quiet:=httptest.NewRecorder()
	app.handleRawActivity(quiet,httptest.NewRequest(http.MethodGet,"/api/activity-sessions/activity?session_id=1",nil))
	var quietPayload struct{Messages []rawActivityMessage `json:"messages"`}
	if err:=json.Unmarshal(quiet.Body.Bytes(),&quietPayload);err!=nil{t.Fatal(err)}
	if len(quietPayload.Messages)!=0{t.Fatalf("unchanged baseline traffic exposed %d messages",len(quietPayload.Messages))}
	_,err=app.db.Exec(`INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,dlc,data) VALUES
		(5,1,'2026-12-12T10:00:04Z','vcan0',291,1,X'03'),
		(6,1,'2026-12-12T10:00:05Z','vcan0',292,1,X'55')`)
	if err!=nil{t.Fatal(err)}
	response:=httptest.NewRecorder()
	app.handleRawActivity(response,httptest.NewRequest(http.MethodGet,"/api/activity-sessions/activity?session_id=1",nil))
	if response.Code!=http.StatusOK{t.Fatalf("activity: %d %s",response.Code,response.Body.String())}
	var payload struct {
		Messages []rawActivityMessage `json:"messages"`
		FrameCount int64 `json:"frame_count"`
		ObservedFrameCount int64 `json:"observed_frame_count"`
		BaselineApplied bool `json:"baseline_applied"`
	}
	if err:=json.Unmarshal(response.Body.Bytes(),&payload);err!=nil{t.Fatal(err)}
	if !payload.BaselineApplied{t.Fatal("expected baseline filtering to be active")}
	if len(payload.Messages)!=2{t.Fatalf("visible messages=%d, want control message and new message",len(payload.Messages))}
	if payload.FrameCount!=3||payload.ObservedFrameCount!=3{t.Fatalf("visible/observed frame counts=%d/%d, want 3/3",payload.FrameCount,payload.ObservedFrameCount)}
	foundControl,foundNew:=false,false
	for _,message:=range payload.Messages{
		if message.CANID==291{
			foundControl=true
			if len(message.Bytes)==0||len(message.Bytes[0].Bits)==0||!message.Bytes[0].Bits[1].BaselineChanged{
				t.Fatal("expected stable bit 1 of control message to be marked as changed from baseline")
			}
		}
		if message.CANID==292{foundNew=message.NewSinceBaseline}
	}
	if !foundControl||!foundNew{t.Fatalf("control message visible=%v, new message marked new=%v",foundControl,foundNew)}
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

func TestActivitySessionsCanRunSimultaneouslyOnDifferentNetworks(t *testing.T) {
	app := newActivitySessionTestApp(t)

	var hsNetworkID int64
	if _, err := app.db.Exec(`
		INSERT INTO networks(name,interface,description,created_at,network_type,network_key)
		VALUES('Ford Transit HS-CAN','can0','Test HS-CAN network','2026-12-15T00:00:00Z','physical','physical:hs-can:can0')
	`); err != nil {
		t.Fatal(err)
	}
	if err := app.db.QueryRow(`SELECT id FROM networks WHERE network_key='physical:hs-can:can0'`).Scan(&hsNetworkID); err != nil {
		t.Fatal(err)
	}
	if _, err := app.db.Exec(`
		INSERT INTO captures(id,started_at,interface,mode,frame_count,network_id)
		VALUES(2,'2026-12-15T00:00:00Z','can0','listen-only',0,?)
	`, hsNetworkID); err != nil {
		t.Fatal(err)
	}
	app.capture.mu.Lock()
	app.capture.statuses["can0"] = CaptureStatus{Running:true,CaptureID:2,Interface:"can0"}
	app.capture.mu.Unlock()

	for _, iface := range []string{"vcan0","can0"} {
		req := httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",strings.NewReader(`{"interface":"`+iface+`"}`))
		res := httptest.NewRecorder()
		app.handleActivitySessionStart(res,req)
		if res.Code != http.StatusOK {
			t.Fatalf("start session on %s: status=%d body=%s",iface,res.Code,res.Body.String())
		}
	}

	var activeCount int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM activity_sessions WHERE status='active'`).Scan(&activeCount); err != nil {
		t.Fatal(err)
	}
	if activeCount != 2 {
		t.Fatalf("active sessions = %d, want one per network (2)",activeCount)
	}

	duplicate := httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",strings.NewReader(`{"interface":"vcan0"}`))
	duplicateResult := httptest.NewRecorder()
	app.handleActivitySessionStart(duplicateResult,duplicate)
	if duplicateResult.Code != http.StatusConflict {
		t.Fatalf("duplicate same-network session status=%d, want conflict; body=%s",duplicateResult.Code,duplicateResult.Body.String())
	}
}
