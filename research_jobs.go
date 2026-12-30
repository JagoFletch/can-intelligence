package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "fmt"
 "time"
)

func initResearchJobs(db *sql.DB)error{
 _,err:=db.Exec(`
 CREATE TABLE IF NOT EXISTS research_jobs (
 id INTEGER PRIMARY KEY,
 batch_id INTEGER NOT NULL,
 script TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('queued','running','completed','failed')),
 result TEXT NOT NULL DEFAULT '',
 error TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 UNIQUE(batch_id,script),
 FOREIGN KEY(batch_id) REFERENCES research_batches(id));
 CREATE INDEX IF NOT EXISTS research_jobs_state ON research_jobs(state,id);
 UPDATE research_jobs SET state='queued' WHERE state='running';
 `)
 return err
}

func (r *researchService) enqueueScript(ctx context.Context,batchID int64,script string)error{
 if batchID<=0||len(script)==0||len(script)>16384{return errors.New("invalid analysis job")}
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled{return errors.New("research disabled")}
 result,err:=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_jobs(batch_id,script,state,created_at,updated_at)
 SELECT id,?,'queued',datetime('now'),datetime('now') FROM research_batches WHERE id=? AND physical_frames>0
 AND (SELECT COUNT(*) FROM research_jobs WHERE state IN ('queued','running'))<20`,script,batchID)
 if err!=nil{return err}
 if n,_:=result.RowsAffected();n==0{return errors.New("duplicate, missing batch or queue full")}
 return nil
}

type researchExecutor interface{
 execute(context.Context,string,json.RawMessage)(json.RawMessage,error)
}

func (r *researchService) runScriptJob(parent context.Context,executor researchExecutor)error{
 r.mu.Lock()
 if !r.enabled{r.mu.Unlock();return nil}
 ctx,cancel:=context.WithTimeout(parent,30*time.Second)
 r.cancel=cancel
 var id,batchID int64
 var script string
 err:=r.db.QueryRowContext(ctx,"SELECT id,batch_id,script FROM research_jobs WHERE state='queued' ORDER BY id LIMIT 1").Scan(&id,&batchID,&script)
 if err==nil{_,err=r.db.ExecContext(ctx,"UPDATE research_jobs SET state='running',updated_at=datetime('now') WHERE id=?",id)}
 if err!=nil{r.cancel=nil;cancel();r.mu.Unlock();if errors.Is(err,sql.ErrNoRows){return nil};return err}
 r.state="analysing"
 r.mu.Unlock()
 defer func(){cancel();r.mu.Lock();r.cancel=nil;r.mu.Unlock()}()
 var summary string
 err=r.db.QueryRowContext(ctx,"SELECT summary FROM research_batches WHERE id=?",batchID).Scan(&summary)
 var output json.RawMessage
 if err==nil{output,err=executor.execute(ctx,script,json.RawMessage(summary))}
 if err==nil&&!json.Valid(output){err=errors.New("invalid analysis output")}
 r.mu.Lock();defer r.mu.Unlock()
 finish,c:=context.WithTimeout(context.Background(),2*time.Second);defer c()
 state,result,message:="completed",string(output),""
 if !r.enabled||parent.Err()!=nil||errors.Is(ctx.Err(),context.Canceled){state,result,message="queued","",""}else if err!=nil{state,result,message="failed","",fmt.Sprintf("%.512s",err.Error())}
 _,saveErr:=r.db.ExecContext(finish,"UPDATE research_jobs SET state=?,result=?,error=?,updated_at=datetime('now') WHERE id=?",state,result,message,id)
 if r.enabled{r.state="gathering"}
 return saveErr
}
