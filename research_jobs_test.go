package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "path/filepath"
 "testing"
)

type fakeResearchExecutor struct{}
func(fakeResearchExecutor)execute(ctx context.Context,script string,input json.RawMessage)(json.RawMessage,error){return json.RawMessage(`{"ok":true}`),nil}

func TestResearchJobLifecycle(t *testing.T){
 source,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer source.Close()
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),source);if err!=nil{t.Fatal(err)};defer r.db.Close()
 ctx:=context.Background()
 if err=r.setEnabled(ctx,true);err!=nil{t.Fatal(err)}
 _,err=r.db.Exec("INSERT INTO research_batches(id,first_frame,last_frame,physical_frames,summary,created_at) VALUES(1,1,2,2,'[]',datetime('now'))");if err!=nil{t.Fatal(err)}
 if err=r.enqueueScript(ctx,1,"print('{}')");err!=nil{t.Fatal(err)}
 if err=r.enqueueScript(ctx,1,"print('{}')");err==nil{t.Fatal("duplicate accepted")}
 if err=r.runScriptJob(ctx,fakeResearchExecutor{});err!=nil{t.Fatal(err)}
 var state,result string
 if err=r.db.QueryRow("SELECT state,result FROM research_jobs").Scan(&state,&result);err!=nil||state!="completed"||result!=`{"ok":true}`{t.Fatalf("%s %s %v",state,result,err)}
 if err=r.setEnabled(ctx,false);err!=nil{t.Fatal(err)}
 if err=r.enqueueScript(ctx,1,"print('[]')");err==nil{t.Fatal("disabled queue accepted job")}
}
func TestSandboxRejectsInvalidImage(t *testing.T){
 if _,err:=(researchSandbox{image:"python:latest"}).execute(context.Background(),"print('{}')",json.RawMessage("[]"));err==nil{t.Fatal("unpinned image accepted")}
}
