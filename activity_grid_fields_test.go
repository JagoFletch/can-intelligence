package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestGridHiddenBitIsMonitoredAndReactivatedIndependently(t *testing.T) {
	app := newActivitySessionTestApp(t)
	_, err := app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-13T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
	if err != nil { t.Fatal(err) }
	started := httptest.NewRecorder()
	app.handleActivitySessionStart(started, httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
	if started.Code != http.StatusOK { t.Fatalf("start: %d %s",started.Code,started.Body.String()) }
	var start struct { Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` } `json:"session"` }
	if err := json.Unmarshal(started.Body.Bytes(),&start); err != nil { t.Fatal(err) }
	sid := start.Session.ID
	insert := func(id int, value []byte) {
		t.Helper()
		_,err:=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(?,1,?, 'vcan0',291,0,0,0,1,?)",id,"2026-12-13T00:00:00."+strconv.Itoa(id)+"00Z",value)
		if err!=nil { t.Fatal(err) }
	}
	insert(2,[]byte{0x00})
	cursor:=start.Session.StartFrameID-1
	poll:=func() {
		t.Helper()
		response:=httptest.NewRecorder()
		req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid?session_id="+strconv.FormatInt(sid,10)+"&after_frame_id="+strconv.FormatInt(cursor,10),nil)
		app.handleActivityGrid(response,req)
		if response.Code!=http.StatusOK { t.Fatalf("poll: %d %s",response.Code,response.Body.String()) }
		var result struct { NextFrameID int64 `json:"next_frame_id"` }
		if err:=json.Unmarshal(response.Body.Bytes(),&result);err!=nil { t.Fatal(err) }
		cursor=result.NextFrameID
	}
	hide:=func(startBit int) {
		t.Helper()
		body:=`{"session_id":`+strconv.FormatInt(sid,10)+`,"can_id":291,"extended":false,"start_bit":`+strconv.Itoa(startBit)+`,"bit_length":1,"action":"hide"}`
		response:=httptest.NewRecorder()
		app.handleActivityGridFieldFilter(response,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/field-filter",strings.NewReader(body)))
		if response.Code!=http.StatusOK { t.Fatalf("hide bit %d: %d %s",startBit,response.Code,response.Body.String()) }
	}
	readFilters:=func() map[int]string {
		t.Helper()
		response:=httptest.NewRecorder()
		req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid/message?session_id="+strconv.FormatInt(sid,10)+"&can_id=291&extended=0",nil)
		app.handleActivityGridMessage(response,req)
		if response.Code!=http.StatusOK { t.Fatalf("detail: %d %s",response.Code,response.Body.String()) }
		var result struct { Filters []activityGridFieldFilter `json:"field_filters"` }
		if err:=json.Unmarshal(response.Body.Bytes(),&result);err!=nil { t.Fatal(err) }
		states:=map[int]string{}
		for _,filter:=range result.Filters { if filter.BitLength==1 { states[filter.StartBit]=filter.Status } }
		return states
	}
	poll()
	hide(0)
	hide(1)
	insert(3,[]byte{0x01})
	poll()
	states:=readFilters()
	if states[0]!="reactivated" { t.Fatalf("changed bit 0 status=%q; states=%v",states[0],states) }
	if states[1]!="hidden" { t.Fatalf("unchanged bit 1 should remain hidden, got %q",states[1]) }
	insert(4,[]byte{0x03})
	poll()
	states=readFilters()
	if states[0]!="reactivated" || states[1]!="reactivated" { t.Fatalf("both independently changed bits should be reinstated: %v",states) }
	clearBody:=`{"session_id":`+strconv.FormatInt(sid,10)+`,"action":"clear_to_now"}`
	clear:=httptest.NewRecorder()
	app.handleActivityGridFilter(clear,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/filter",strings.NewReader(clearBody)))
	if clear.Code!=http.StatusOK { t.Fatalf("clear baseline: %d %s",clear.Code,clear.Body.String()) }
	states=readFilters()
	if states[0]!="hidden" || states[1]!="hidden" { t.Fatalf("new baseline should reset prior reactivations to hidden: %v",states) }
	insert(5,[]byte{0x02})
	poll()
	states=readFilters()
	if states[0]!="reactivated" || states[1]!="hidden" { t.Fatalf("post-baseline bit change was not isolated: %v",states) }
	var rawFrames int
	if err:=app.db.QueryRow("SELECT COUNT(*) FROM can_frames").Scan(&rawFrames);err!=nil { t.Fatal(err) }
	if rawFrames!=5 { t.Fatalf("raw frames=%d, want 5 retained",rawFrames) }
}

func TestGridHiddenByteIsReactivatedWhenValueChanges(t *testing.T) {
	app:=newActivitySessionTestApp(t)
	_,err:=app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-13T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
	if err!=nil { t.Fatal(err) }
	started:=httptest.NewRecorder()
	app.handleActivitySessionStart(started,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
	var start struct { Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` } `json:"session"` }
	if err:=json.Unmarshal(started.Body.Bytes(),&start);err!=nil { t.Fatal(err) }
	_,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(2,1,'2026-12-13T00:00:00.200Z','vcan0',291,0,0,0,1,X'12')")
	if err!=nil { t.Fatal(err) }
	poll:=func(cursor int64) int64 {
		t.Helper();response:=httptest.NewRecorder()
		req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid?session_id="+strconv.FormatInt(start.Session.ID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10),nil)
		app.handleActivityGrid(response,req)
		if response.Code!=http.StatusOK { t.Fatalf("poll: %d %s",response.Code,response.Body.String()) }
		var result struct { Next int64 `json:"next_frame_id"` }
		if err:=json.Unmarshal(response.Body.Bytes(),&result);err!=nil { t.Fatal(err) };return result.Next
	}
	cursor:=poll(start.Session.StartFrameID-1)
	body:=`{"session_id":`+strconv.FormatInt(start.Session.ID,10)+`,"can_id":291,"extended":false,"start_bit":0,"bit_length":8,"action":"hide"}`
	hide:=httptest.NewRecorder()
	app.handleActivityGridFieldFilter(hide,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/field-filter",strings.NewReader(body)))
	if hide.Code!=http.StatusOK { t.Fatalf("hide byte: %d %s",hide.Code,hide.Body.String()) }
	_,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(3,1,'2026-12-13T00:00:00.300Z','vcan0',291,0,0,0,1,X'13')")
	if err!=nil { t.Fatal(err) }
	poll(cursor)
	detail:=httptest.NewRecorder()
	req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid/message?session_id="+strconv.FormatInt(start.Session.ID,10)+"&can_id=291&extended=0",nil)
	app.handleActivityGridMessage(detail,req)
	var result struct { Filters []activityGridFieldFilter `json:"field_filters"` }
	if err:=json.Unmarshal(detail.Body.Bytes(),&result);err!=nil { t.Fatal(err) }
	if len(result.Filters)!=1 || result.Filters[0].BitLength!=8 || result.Filters[0].Status!="reactivated" { t.Fatalf("byte did not automatically reactivate: %+v body=%s",result.Filters,detail.Body.String()) }
}


func TestLegacyWholeIDExclusionBecomesMonitoredFields(t *testing.T) {
	app:=newActivitySessionTestApp(t)
	_,err:=app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-13T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
	if err!=nil{t.Fatal(err)}
	started:=httptest.NewRecorder()
	app.handleActivitySessionStart(started,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
	if started.Code!=http.StatusOK{t.Fatalf("start: %d %s",started.Code,started.Body.String())}
	var start struct{Session struct{ID int64 `json:"id"`;StartFrameID int64 `json:"start_frame_id"`}`json:"session"`}
	if err:=json.Unmarshal(started.Body.Bytes(),&start);err!=nil{t.Fatal(err)}
	_,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(2,1,'2026-12-13T00:00:00.200Z','vcan0',291,0,0,0,1,X'01'),(3,1,'2026-12-13T00:00:00.300Z','vcan0',291,0,0,0,1,X'01')")
	if err!=nil{t.Fatal(err)}
	_,err=app.db.Exec("INSERT INTO activity_grid_filters(session_id,can_id,is_extended,reason,through_frame_id,created_at) VALUES(?,291,0,'regular',9223372036854775807,'2026-12-13T00:00:00Z')",start.Session.ID)
	if err!=nil{t.Fatal(err)}
	poll:=func(cursor int64) []gridStat{
		t.Helper();response:=httptest.NewRecorder()
		req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid?session_id="+strconv.FormatInt(start.Session.ID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10),nil)
		app.handleActivityGrid(response,req)
		if response.Code!=http.StatusOK{t.Fatalf("poll: %d %s",response.Code,response.Body.String())}
		var result struct{Next int64 `json:"next_frame_id"`;Messages []gridStat `json:"messages"`}
		if err:=json.Unmarshal(response.Body.Bytes(),&result);err!=nil{t.Fatal(err)}
		return append([]gridStat{{LastFrameID:result.Next}},result.Messages...)
	}
	first:=poll(start.Session.StartFrameID-1)
	if len(first)!=2||first[1].CANID!=291||first[1].ReactivatedFields!=0{t.Fatalf("legacy ID should remain visible with stable fields filtered individually: %+v",first)}
	var filterReason string
	if err:=app.db.QueryRow("SELECT reason FROM activity_grid_filters WHERE session_id=?",start.Session.ID).Scan(&filterReason);err!=nil{t.Fatal(err)}
	if filterReason!="field_migrated"{t.Fatalf("legacy filter reason=%q, want field_migrated",filterReason)}
	var hiddenCount int
	if err:=app.db.QueryRow("SELECT COUNT(*) FROM activity_grid_field_filters WHERE session_id=? AND status='hidden'",start.Session.ID).Scan(&hiddenCount);err!=nil{t.Fatal(err)}
	if hiddenCount!=1{t.Fatalf("converted hidden field count=%d, want 1 byte",hiddenCount)}
	_,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(4,1,'2026-12-13T00:00:00.400Z','vcan0',291,0,0,0,1,X'02')")
	if err!=nil{t.Fatal(err)}
	second:=poll(3)
	if len(second)!=2||second[1].CANID!=291||second[1].ReactivatedFields!=1{t.Fatalf("legacy whole-ID filter suppressed changed field: %+v",second)}
}
