package main

import (
 "context"
 "database/sql"
 "net/http"
 "net/http/httptest"
 "path/filepath"
 "strings"
 "testing"
)

func TestResearchPersistenceAndProfiling(t *testing.T){
 source,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer source.Close()
 source.SetMaxOpenConns(1)
 _,err=source.Exec(`CREATE TABLE can_frames(id INTEGER PRIMARY KEY,interface TEXT,can_id INTEGER,is_extended INTEGER,dlc INTEGER,data BLOB,is_remote INTEGER,is_error INTEGER);
 INSERT INTO can_frames VALUES(1,'can0',256,0,2,X'0102',0,0),(2,'can0',256,0,2,X'0106',0,0),(3,'vcan0',256,0,2,X'FFFF',0,0);`)
 if err!=nil{t.Fatal(err)}
 path:=filepath.Join(t.TempDir(),"research.db")
 r,err:=openResearch(path,source);if err!=nil{t.Fatal(err)}
 ctx:=context.Background()
 if err=r.analyseBatch(ctx);err!=nil{t.Fatal(err)}
 s,err:=r.status(ctx);if err!=nil||s.Enabled||s.Watermark!=0{t.Fatalf("disabled state: %+v %v",s,err)}
 if err=r.setEnabled(ctx,true);err!=nil{t.Fatal(err)}
 if err=r.analyseBatch(ctx);err!=nil{t.Fatal(err)}
 s,err=r.status(ctx);if err!=nil||!s.Enabled||s.Watermark!=3||s.Batches!=1||s.Frames!=2{t.Fatalf("profile state: %+v %v",s,err)}
 var summary string
 if err=r.db.QueryRow("SELECT summary FROM research_batches").Scan(&summary);err!=nil||!strings.Contains(summary,`"changed_mask":[0,4]`){t.Fatalf("summary: %s %v",summary,err)}
 if err=r.db.Close();err!=nil{t.Fatal(err)}
 r,err=openResearch(path,source);if err!=nil{t.Fatal(err)};defer r.db.Close()
 if err=r.analyseBatch(ctx);err!=nil{t.Fatal(err)}
 s,err=r.status(ctx);if err!=nil||!s.Enabled||s.Frames!=2||s.Batches!=1{t.Fatalf("reopened state: %+v %v",s,err)}
 if err=r.setEnabled(ctx,false);err!=nil{t.Fatal(err)}
 if _,err=source.Exec("INSERT INTO can_frames VALUES(4,'can1',256,0,1,X'FF',0,0)");err!=nil{t.Fatal(err)}
 if err=r.analyseBatch(ctx);err!=nil{t.Fatal(err)}
 s,err=r.status(ctx);if err!=nil||s.Enabled||s.Watermark!=3{t.Fatalf("disabled state: %+v %v",s,err)}
}

func TestResearchControl(t *testing.T){
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 for _,tc:=range []struct{body string;header bool;want int}{
 {`{"enabled":true}`,false,403},
 {`{}`,true,400},
 {`{"enabled":true} {}`,true,400},
 {`{"enabled":true}`,true,200},
 {`{"enabled":false}`,true,200},
 {`{"max_executions":1}`,true,200},
 {`{"max_executions":1000}`,true,200},
 {`{"max_executions":0}`,true,200},
 {`{"max_executions":-1}`,true,400},
 {`{"max_executions":1.5}`,true,400},
 {`{"enabled":true,"max_executions":3}`,true,400},
 }{
 req:=httptest.NewRequest(http.MethodPost,"/api/research/status",strings.NewReader(tc.body))
 req.Header.Set("Content-Type","application/json");if tc.header{req.Header.Set("X-Research-Control","1")}
 w:=httptest.NewRecorder();r.handle(w,req)
 if w.Code!=tc.want{t.Fatalf("%s: got %d want %d",tc.body,w.Code,tc.want)}
 }
}

func TestResearchExecutionLimitPersistence(t *testing.T){
 path:=filepath.Join(t.TempDir(),"research.db")
 r,err:=openResearch(path,nil);if err!=nil{t.Fatal(err)}
 s,err:=r.status(context.Background());if err!=nil||s.MaxExecutions!=3{t.Fatalf("default: %+v %v",s,err)}
 req:=httptest.NewRequest(http.MethodPost,"/api/research/status",strings.NewReader(`{"max_executions":0}`))
 req.Header.Set("Content-Type","application/json");req.Header.Set("X-Research-Control","1")
 w:=httptest.NewRecorder();r.handle(w,req)
 if w.Code!=200{t.Fatalf("save: %d %s",w.Code,w.Body.String())}
 if err=r.db.Close();err!=nil{t.Fatal(err)}
 r,err=openResearch(path,nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 s,err=r.status(context.Background());if err!=nil||s.MaxExecutions!=0{t.Fatalf("reopened: %+v %v",s,err)}
}
