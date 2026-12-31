package main

import (
 "encoding/json"
 "net/http/httptest"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestResearchWarmupControl(t *testing.T){
 path:=filepath.Join(t.TempDir(),"research.db")
 r,err:=openResearch(path,nil);if err!=nil{t.Fatal(err)}
 deadline:=time.Now().Add(90*time.Second)
 for _,tc:=range []struct{method,body string; header bool; want int; enabled bool}{
 {"GET","",false,200,false},
 {"POST",`{"enabled":true}`,false,403,false},
 {"POST",`{"enabled":true}`,true,200,true},
 {"POST",`{"max_executions":0}`,true,400,true},
 {"POST",`{"enabled":false,"run_id":1}`,true,400,true},
 {"POST",`{"enabled":false}`,true,200,false},
 {"POST",`{"enabled":true}`,true,200,true},
 }{
 req:=httptest.NewRequest(tc.method,"/api/research/status",strings.NewReader(tc.body))
 req.Header.Set("Content-Type","application/json")
 if tc.header{req.Header.Set("X-Research-Control","1")}
 w:=httptest.NewRecorder();r.handleResearchWarmup(w,req,deadline)
 if w.Code!=tc.want{t.Fatalf("%s: %d %s",tc.body,w.Code,w.Body.String())}
 if w.Code==200{
 var s struct{Ready bool; ControlReady bool `json:"control_ready"`; Enabled bool; Seconds int `json:"startup_seconds"`}
 if err=json.Unmarshal(w.Body.Bytes(),&s);err!=nil||s.Ready||!s.ControlReady||s.Enabled!=tc.enabled||s.Seconds<1||s.Seconds>90{t.Fatalf("bad warmup status: %+v %v",s,err)}
 }
 }
 if err=r.db.Close();err!=nil{t.Fatal(err)}
 r,err=openResearch(path,nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 if !r.enabled{t.Fatal("enable preference was not persisted")}
 var steps int
 if err=r.db.QueryRow("SELECT COUNT(*) FROM research_objective_steps").Scan(&steps);err!=nil||steps!=0{t.Fatalf("unexpected investigations: %d %v",steps,err)}
}

func TestResearchStartupReadinessGate(t *testing.T){
 var g researchStartupGate
 start:=time.Unix(1000,0)
 check:=func(at time.Duration,reason string,wantSeconds int64,wantReady bool,wantChecking bool){
  t.Helper()
  state,ready:=g.observe(start.Add(at),reason)
  if ready!=wantReady||state.Seconds!=wantSeconds||state.Checking!=wantChecking||state.Reason!=reason{
   t.Fatalf("at %v: %+v ready=%v",at,state,ready)
  }
 }
 check(0,"Core service slow or unavailable",0,false,false)
 check(time.Second,"",5,false,true)
 check(3*time.Second,"",3,false,true)
 check(4*time.Second,"High system load",0,false,false)
 check(5*time.Second,"",5,false,true)
 check(9*time.Second,"",1,false,true)
 check(10*time.Second,"",0,true,true)
}
