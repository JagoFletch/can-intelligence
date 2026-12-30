package main

import (
 "context"
 "database/sql"
 "net/http"
 "net/http/httptest"
 "strings"
 "testing"
 "time"
)

func TestFuelCalibrationDetector(t *testing.T){
 start:=time.Date(2026,12,30,12,0,0,0,time.UTC)
 s:=fuelCalibrationSession{ID:1,State:"monitoring"}
 d:=fuelDetector{}
 for i:=0;i<=12;i++{d.observe(&s,35,"can0",start.Add(time.Duration(i)*5*time.Second),nil)}
 if s.Baseline==nil||*s.Baseline!=35{t.Fatal("stable baseline not established")}
 // Short rise must not complete calibration.
 for i:=13;i<=17;i++{d.observe(&s,55,"can0",start.Add(time.Duration(i)*5*time.Second),nil)}
 if s.State!="monitoring"||s.Candidate==nil{t.Fatal("candidate missing")}
 d.observe(&s,35,"can0",start.Add(90*time.Second),nil)
 if s.Candidate!=nil{t.Fatal("transient rise retained")}
 // Simulate restart/ignition gap, preserving persisted baseline.
 d=fuelDetector{}
 next:=start.Add(time.Hour)
 // A steady-looking rise at normal polling speed must not pass.
 for i:=0;i<=24;i++{d.observe(&s,175,"can1",next.Add(time.Duration(i)*5*time.Second),nil)}
 if s.State!="monitoring"{t.Fatal("sparse samples accepted")}
 d=fuelDetector{};s.Candidate=nil;s.CandidateAt=""
 next=next.Add(3*time.Minute)
 // Large fluctuations entirely above threshold must also fail.
 for i:=0;i<=480;i++{d.observe(&s,175+float64(i%2)*8,"can1",next.Add(time.Duration(i)*250*time.Millisecond),nil)}
 if s.State!="monitoring"{t.Fatal("unstable rise accepted")}
 d=fuelDetector{};s.Candidate=nil;s.CandidateAt=""
 next=next.Add(3*time.Minute)
 for i:=0;i<=480;i++{d.observe(&s,175,"can1",next.Add(time.Duration(i)*250*time.Millisecond),nil)}
 if s.State!="receipt_pending"||s.Candidate==nil||*s.Candidate!=175||s.CandidateAt!=fuelStamp(next){t.Fatalf("unexpected detection %+v",s)}
 d.observe(&s,80,"can1",next.Add(130*time.Second),nil)
 if *s.Candidate!=175{t.Fatal("pending event overwritten")}
}
func TestFuelCalibrationReceipt(t *testing.T){
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close()
 db.SetMaxOpenConns(1)
 if err=initFuelCalibration(db);err!=nil{t.Fatal(err)}
 a:=&App{db:db}
 post:=func(body string)int{
  w:=httptest.NewRecorder();r:=httptest.NewRequest(http.MethodPost,"/api/fuel/calibration",strings.NewReader(body));a.handleFuelCalibration(w,r);return w.Code
 }
 if status:=post("{\"action\":\"start\"}");status!=200{t.Fatalf("start %d",status)}
 if status:=post("{\"action\":\"start\"}");status!=409{t.Fatalf("duplicate %d",status)}
 if _,err=db.Exec("UPDATE fuel_calibration_sessions SET state='receipt_pending',baseline=35,candidate=175,candidate_at='2026-12-11T07:35:00Z'");err!=nil{t.Fatal(err)}
 if status:=post("{\"action\":\"complete\",\"id\":1,\"litres\":0,\"receipt_at\":\"2026-12-11T07:35:00Z\"}");status!=400{t.Fatalf("invalid litres %d",status)}
 if status:=post("{\"action\":\"complete\",\"id\":1,\"litres\":28.46,\"receipt_at\":\"2026-12-11T07:35:00Z\"}");status!=200{t.Fatalf("complete %d",status)}
 s,err:=scanFuelSession(db.QueryRow("SELECT "+fuelCalibrationColumns+" FROM fuel_calibration_sessions WHERE id=1"))
 if err!=nil||s.State!="complete"||s.Litres==nil||*s.Litres!=28.46{t.Fatalf("saved %+v %v",s,err)}
 if _,err=activeFuelSession(context.Background(),db);err!=sql.ErrNoRows{t.Fatalf("session still active: %v",err)}
 if status:=post("{\"action\":\"start\"}");status!=200{t.Fatalf("new session %d",status)}
}
