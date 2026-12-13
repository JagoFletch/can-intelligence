package main
import (
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "strconv"
 "strings"
 "testing"
)
func TestLiveGridUsesRememberedModeAndIncrementalCursor(t *testing.T) {
 app:=newActivitySessionTestApp(t)
 pref:=httptest.NewRecorder()
 app.handleActivityPreferences(pref,httptest.NewRequest(http.MethodPost,"/api/activity-preferences",strings.NewReader("{\"default_mode\":\"grid\"}")))
 if pref.Code!=http.StatusOK { t.Fatalf("save preference: %d %s",pref.Code,pref.Body.String()) }
 started:=httptest.NewRecorder()
 app.handleActivitySessionStart(started,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
 if started.Code!=http.StatusOK { t.Fatalf("start: %d %s",started.Code,started.Body.String()) }
 var startPayload struct { Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"`; AnalysisMode string `json:"analysis_mode"` } `json:"session"` }
 if err:=json.Unmarshal(started.Body.Bytes(),&startPayload);err!=nil { t.Fatal(err) }
 if startPayload.Session.AnalysisMode!="grid" { t.Fatalf("session mode=%q, want grid",startPayload.Session.AnalysisMode) }
 _,err:=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES (2,1,'2026-12-11T00:00:00.100Z','vcan0',291,0,0,0,1,X'01'),(3,1,'2026-12-11T00:00:00.200Z','vcan0',291,0,0,0,1,X'02'),(4,1,'2026-12-11T00:00:00.300Z','vcan0',292,0,0,0,1,X'03')")
 if err!=nil { t.Fatal(err) }
 read:=func(cursor int64) (*httptest.ResponseRecorder,struct { NextFrameID int64 `json:"next_frame_id"`; Processed int64 `json:"processed_frames"`; Messages []gridStat `json:"messages"` }) {
  response:=httptest.NewRecorder()
  req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid?session_id="+strconv.FormatInt(startPayload.Session.ID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10),nil)
  app.handleActivityGrid(response,req)
  var payload struct { NextFrameID int64 `json:"next_frame_id"`; Processed int64 `json:"processed_frames"`; Messages []gridStat `json:"messages"` }
  if err:=json.Unmarshal(response.Body.Bytes(),&payload);err!=nil { t.Fatal(err) };return response,payload
 }
 response,payload:=read(startPayload.Session.StartFrameID-1)
 if response.Code!=http.StatusOK { t.Fatalf("grid read: %d %s",response.Code,response.Body.String()) }
 if payload.Processed!=3||payload.NextFrameID!=4 { t.Fatalf("first poll processed=%d cursor=%d, want 3/4",payload.Processed,payload.NextFrameID) }
 if len(payload.Messages)!=2 { t.Fatalf("grid messages=%d, want 2",len(payload.Messages)) }
 reloadResponse,reloadPayload:=read(0);if reloadResponse.Code!=http.StatusOK||reloadPayload.Processed!=0||len(reloadPayload.Messages)!=2 { t.Fatalf("reloaded grid should resume persisted cursor without replay: status=%d processed=%d messages=%d",reloadResponse.Code,reloadPayload.Processed,len(reloadPayload.Messages)) }
 _,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(5,1,'2026-12-11T00:00:00.400Z','vcan0',291,0,0,0,1,X'04')")
 if err!=nil { t.Fatal(err) }
 response,payload=read(payload.NextFrameID)
 if response.Code!=http.StatusOK||payload.Processed!=1 { t.Fatalf("second poll: status=%d processed=%d body=%s",response.Code,payload.Processed,response.Body.String()) }
 found:=false;for _,message:=range payload.Messages { if message.CANID==291 { found=true;if message.Frames!=3 { t.Fatalf("cumulative frames=%d, want 3",message.Frames) } } };if !found { t.Fatal("grid did not retain cumulative CAN ID") }
 detail:=httptest.NewRecorder()
 detailReq:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid/message?session_id="+strconv.FormatInt(startPayload.Session.ID,10)+"&can_id=291&extended=0",nil)
 app.handleActivityGridMessage(detail,detailReq)
 if detail.Code!=http.StatusOK { t.Fatalf("grid message detail: %d %s",detail.Code,detail.Body.String()) }
 var detailPayload struct { Message rawActivityMessage `json:"message"` }
 if err:=json.Unmarshal(detail.Body.Bytes(),&detailPayload);err!=nil { t.Fatal(err) }
 if detailPayload.Message.DLC!=1||detailPayload.Message.Frames!=3||len(detailPayload.Message.Bytes)!=1 { t.Fatalf("unexpected selected message detail: %+v",detailPayload.Message) }
 clearBody:="{\"session_id\":"+strconv.FormatInt(startPayload.Session.ID,10)+",\"action\":\"clear_to_now\"}"
 clear:=httptest.NewRecorder();app.handleActivityGridFilter(clear,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/filter",strings.NewReader(clearBody)))
 if clear.Code!=http.StatusOK { t.Fatalf("clear: %d %s",clear.Code,clear.Body.String()) }
 response,payload=read(payload.NextFrameID)
 if response.Code!=http.StatusOK||len(payload.Messages)!=0 { t.Fatalf("clear-to-now did not hide prior IDs: status=%d messages=%d",response.Code,len(payload.Messages)) }
 _,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES(6,1,'2026-12-11T00:00:00.500Z','vcan0',291,0,0,0,1,X'05')")
 if err!=nil { t.Fatal(err) }
 response,payload=read(payload.NextFrameID)
 if response.Code!=http.StatusOK||len(payload.Messages)!=1||payload.Messages[0].CANID!=291 { t.Fatalf("new post-clear activity missing: status=%d messages=%+v",response.Code,payload.Messages) }
 var rawCount int;if err:=app.db.QueryRow("SELECT COUNT(*) FROM can_frames").Scan(&rawCount);err!=nil { t.Fatal(err) };if rawCount!=6 { t.Fatalf("raw frame count=%d, want 6",rawCount) }
}


func TestLiveGridPreservesFirstSeenAcrossPollingBatches(t *testing.T) {
 app := newActivitySessionTestApp(t)
 _, err := app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-11T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
 if err != nil { t.Fatal(err) }
 started := httptest.NewRecorder()
 app.handleActivitySessionStart(started, httptest.NewRequest(http.MethodPost, "/api/activity-sessions/start", nil))
 if started.Code != http.StatusOK { t.Fatalf("start: %d %s", started.Code, started.Body.String()) }
 var startPayload struct {
  Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` } `json:"session"`
 }
 if err := json.Unmarshal(started.Body.Bytes(), &startPayload); err != nil { t.Fatal(err) }
 sessionID := startPayload.Session.ID
 insert := func(values string) {
  t.Helper()
  _, err := app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES " + values)
  if err != nil { t.Fatal(err) }
 }
 insert("(2,1,'2026-12-11T00:00:00.000Z','vcan0',291,0,0,0,1,X'01')," +
  "(3,1,'2026-12-11T00:00:00.250Z','vcan0',292,0,0,0,1,X'01')," +
  "(4,1,'2026-12-11T00:00:00.500Z','vcan0',291,0,0,0,1,X'02')," +
  "(5,1,'2026-12-11T00:00:01.000Z','vcan0',291,0,0,0,1,X'03')," +
  "(6,1,'2026-12-11T00:00:01.500Z','vcan0',291,0,0,0,1,X'04')")
 read := func(cursor int64) []gridStat {
  t.Helper()
  response := httptest.NewRecorder()
  request := httptest.NewRequest(http.MethodGet, "/api/activity-sessions/grid?session_id="+strconv.FormatInt(sessionID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10), nil)
  app.handleActivityGrid(response, request)
  if response.Code != http.StatusOK { t.Fatalf("grid poll: %d %s", response.Code, response.Body.String()) }
  var result struct { NextFrameID int64 `json:"next_frame_id"`; Messages []gridStat `json:"messages"` }
  if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil { t.Fatal(err) }
  return result.Messages
 }
 firstBatch := read(startPayload.Session.StartFrameID-1)
 var originalFirstSeen string
 for _, message := range firstBatch { if message.CANID == 291 { originalFirstSeen = message.FirstSeen } }
 if originalFirstSeen != "2026-12-11T00:00:00.000Z" { t.Fatalf("initial first_seen=%q", originalFirstSeen) }
 insert("(7,1,'2026-12-11T00:00:02.000Z','vcan0',291,0,0,0,1,X'05')," +
  "(8,1,'2026-12-11T00:00:02.500Z','vcan0',291,0,0,0,1,X'06')," +
  "(9,1,'2026-12-11T00:00:03.000Z','vcan0',291,0,0,0,1,X'07')," +
  "(10,1,'2026-12-11T00:00:03.500Z','vcan0',291,0,0,0,1,X'08')")
 secondBatch := read(6)
 if len(secondBatch) != 2 { t.Fatalf("grid should retain two IDs, got %d", len(secondBatch)) }
 if secondBatch[0].CANID != 291 || secondBatch[1].CANID != 292 { t.Fatalf("grid order changed after later activity: %+v", secondBatch) }
 message := secondBatch[0]
 if message.FirstSeen != originalFirstSeen { t.Fatalf("first_seen moved from %q to %q after later polling batch", originalFirstSeen, message.FirstSeen) }
 if message.Frames != 8 || message.LastSeen != "2026-12-11T00:00:03.500Z" { t.Fatalf("unexpected cumulative message stats: %+v", message) }
 if !message.Regular { t.Fatalf("regular-message detection lost the full session span: %+v", message) }
}
