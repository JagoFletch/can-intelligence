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
func TestLiveGridHidesRegularMessagesAndCanRestoreThem(t *testing.T) {
 app:=newActivitySessionTestApp(t)
 _,err:=app.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','grid','2026-12-11T00:00:00Z') ON CONFLICT(preference_key) DO UPDATE SET value='grid'")
 if err!=nil { t.Fatal(err) }
 started:=httptest.NewRecorder();app.handleActivitySessionStart(started,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil))
 if started.Code!=http.StatusOK { t.Fatalf("start: %d %s",started.Code,started.Body.String()) }
 var session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` }
 var startPayload struct { Session struct { ID int64 `json:"id"`; StartFrameID int64 `json:"start_frame_id"` } `json:"session"` }
 if err:=json.Unmarshal(started.Body.Bytes(),&startPayload);err!=nil { t.Fatal(err) };session.ID=startPayload.Session.ID;session.StartFrameID=startPayload.Session.StartFrameID
 values:=make([]string,0,8);for i:=0;i<8;i++ { seconds:=i/2;millis:=100+(i%2)*500;values=append(values,fmt.Sprintf("(%d,1,'2026-12-11T00:00:%02d.%03dZ','vcan0',291,0,0,0,1,X'01')",2+i,seconds,millis)) }
 if _,err=app.db.Exec("INSERT INTO can_frames(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES "+strings.Join(values,","));err!=nil { t.Fatal(err) }
 cursor:=int64(1)
 read:=func() (int,*httptest.ResponseRecorder,[]gridStat,int64) {
  response:=httptest.NewRecorder();req:=httptest.NewRequest(http.MethodGet,"/api/activity-sessions/grid?session_id="+strconv.FormatInt(session.ID,10)+"&after_frame_id="+strconv.FormatInt(cursor,10),nil);app.handleActivityGrid(response,req)
  var payload struct { NextFrameID int64 `json:"next_frame_id"`; Messages []gridStat `json:"messages"` };if err:=json.Unmarshal(response.Body.Bytes(),&payload);err!=nil { t.Fatal(err) };return response.Code,response,payload.Messages,payload.NextFrameID
 }
 code,response,messages,next:=read();if code!=http.StatusOK { t.Fatalf("grid read: %d %s",code,response.Body.String()) };if len(messages)!=1||!messages[0].Regular { t.Fatalf("expected one regularly repeating message, got %+v",messages) };cursor=next
 hide:=httptest.NewRecorder();body:="{\"session_id\":"+strconv.FormatInt(session.ID,10)+",\"action\":\"hide_regular\"}";app.handleActivityGridFilter(hide,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/filter",strings.NewReader(body)))
 if hide.Code!=http.StatusOK { t.Fatalf("hide regular: %d %s",hide.Code,hide.Body.String()) }
 code,response,messages,next=read();if code!=http.StatusOK||len(messages)!=0 { t.Fatalf("regular ID remained visible: status=%d messages=%+v body=%s",code,messages,response.Body.String()) }
 restore:=httptest.NewRecorder();body="{\"session_id\":"+strconv.FormatInt(session.ID,10)+",\"action\":\"restore\"}";app.handleActivityGridFilter(restore,httptest.NewRequest(http.MethodPost,"/api/activity-sessions/grid/filter",strings.NewReader(body)))
 if restore.Code!=http.StatusOK { t.Fatalf("restore: %d %s",restore.Code,restore.Body.String()) }
 code,response,messages,_=read();if code!=http.StatusOK||len(messages)!=1 { t.Fatalf("restore did not show the ID again: status=%d messages=%+v body=%s",code,messages,response.Body.String()) }
 var rawCount int;if err:=app.db.QueryRow("SELECT COUNT(*) FROM can_frames").Scan(&rawCount);err!=nil { t.Fatal(err) };if rawCount!=9 { t.Fatalf("raw frames=%d, want 9 retained",rawCount) }
}
