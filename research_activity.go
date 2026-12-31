package main

import (
 "context"
 "database/sql"
 "log"
 "time"
)

type researchActivityInterval struct {
 Kind string `json:"kind"`
 StartMS int64 `json:"start_ms"`
 EndMS int64 `json:"end_ms"`
}

func initResearchActivity(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_activity (
 id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('llm','script')),
 start_ms INTEGER NOT NULL,end_ms INTEGER NOT NULL);
 CREATE INDEX IF NOT EXISTS research_activity_time ON research_activity(end_ms);
 DELETE FROM research_activity WHERE end_ms < CAST(strftime('%s','now') AS INTEGER)*1000-172800000;`)
 return err
}

// Record only intervals that are actually executed, not time spent queued.
// An unfinished interval is never extended across downtime or a crash.
func(r *researchService) beginActivity(kind string)func(){
 start:=time.Now()
 r.mu.Lock()
 r.activityKind=kind
 r.activityStart=start.UnixMilli()
 r.mu.Unlock()
 return func(){
 end:=time.Now().UnixMilli()
 r.mu.Lock()
 defer r.mu.Unlock()
 r.activityKind=""
 r.activityStart=0
 ctx,cancel:=context.WithTimeout(context.Background(),time.Second);defer cancel()
 if _,err:=r.db.ExecContext(ctx,"INSERT INTO research_activity(kind,start_ms,end_ms) VALUES(?,?,?)",kind,start.UnixMilli(),end);err!=nil{log.Printf("Research activity history unavailable")}
 if _,err:=r.db.ExecContext(ctx,"DELETE FROM research_activity WHERE end_ms < ?",end-172800000);err!=nil{log.Printf("Research activity retention unavailable")}
 }
}

// Caller holds r.mu. Return bounded minute buckets, measured in milliseconds,
// rather than a potentially unbounded list of historical intervals.
func(r *researchService) activityHistory(ctx context.Context,now int64)([]researchActivityInterval,error){
 cutoff:=now-86400000
 rows,err:=r.db.QueryContext(ctx,"SELECT kind,start_ms,end_ms FROM research_activity WHERE end_ms>=? ORDER BY end_ms DESC LIMIT 4096",cutoff)
 if err!=nil{return nil,err}
 defer rows.Close()
 out:=[]researchActivityInterval{}
 for rows.Next(){var v researchActivityInterval;if err=rows.Scan(&v.Kind,&v.StartMS,&v.EndMS);err!=nil{return nil,err};if v.StartMS<cutoff{v.StartMS=cutoff};if v.EndMS>now{v.EndMS=now};if v.EndMS>v.StartMS{out=append(out,v)}}
 if err=rows.Err();err!=nil{return nil,err}
 if r.activityKind!=""&&r.activityStart>0&&now>=r.activityStart{
 start:=r.activityStart;if start<cutoff{start=cutoff};out=append(out,researchActivityInterval{r.activityKind,start,now})
 }
 return out,nil
}
