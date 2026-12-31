package main

import (
 "context"
 "path/filepath"
 "testing"
 "time"
)

func TestResearchActivityHistory(t *testing.T){
 path:=filepath.Join(t.TempDir(),"research.db")
 r,err:=openResearch(path,nil);if err!=nil{t.Fatal(err)}
 now:=time.Now().UnixMilli()/60000*60000+30000
 current:=now/60000*60000
 _,err=r.db.Exec("INSERT INTO research_activity(kind,start_ms,end_ms) VALUES('llm',?,?),('script',?,?),('llm',?,?)",current-10000,current+5000,current+5000,current+15000,current-90000000,current-89990000)
 if err!=nil{t.Fatal(err)}
 if err=r.db.Close();err!=nil{t.Fatal(err)}
 r,err=openResearch(path,nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 h,err:=r.activityHistory(context.Background(),now);if err!=nil{t.Fatal(err)}
 if len(h.LLM)!=1440||len(h.Script)!=1440||h.BucketMS!=60000{t.Fatal("unexpected bucket layout")}
 if h.LLM[1438]!=10000||h.LLM[1439]!=5000||h.Script[1439]!=10000{t.Fatalf("unexpected activity: %v %v",h.LLM[1438:],h.Script[1438:])}
 var total int64;for _,v:=range h.LLM{total+=v};if total!=15000{t.Fatal("out-of-window activity counted")}
 r.activityKind="script";r.activityStart=current+20000
 h,err=r.activityHistory(context.Background(),now);if err!=nil||h.Script[1439]!=20000{t.Fatalf("active interval missing: %v %v",h.Script[1439],err)}
}

func TestResearchActivityRecordsCompletedWork(t *testing.T){
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 finish:=r.beginActivity("llm")
 if r.activityKind!="llm"{t.Fatal("activity not visible")}
 finish()
 if r.activityKind!=""{t.Fatal("activity not cleared")}
 var count int
 if err=r.db.QueryRow("SELECT COUNT(*) FROM research_activity WHERE kind='llm' AND end_ms>=start_ms").Scan(&count);err!=nil||count!=1{t.Fatalf("completed interval not recorded: %d %v",count,err)}
}
