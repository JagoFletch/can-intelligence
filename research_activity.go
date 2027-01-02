package main

import (
 "context"
 "database/sql"
 "log"
 "strings"
 "time"
)

type researchActivityHistory struct {
 StartMS int64 `json:"start_ms"`
 BucketMS int64 `json:"bucket_ms"`
 LLM []int64 `json:"llm"`
 LocalLLM []int64 `json:"local_llm"`
 Script []int64 `json:"script"`
 BuiltIn []int64 `json:"built_in"`
}
type researchActivityInterval struct {Kind string; StartMS,EndMS int64}

func initResearchActivity(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_activity (
 id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('llm','script','local_llm','built_in')),
 start_ms INTEGER NOT NULL,end_ms INTEGER NOT NULL);
 CREATE INDEX IF NOT EXISTS research_activity_time ON research_activity(end_ms);
 DELETE FROM research_activity WHERE end_ms < CAST(strftime('%s','now') AS INTEGER)*1000-172800000;`)
 if err!=nil{return err}
 // Upgrade earlier installations transactionally, preserving existing history.
 var schema string
 if err=db.QueryRow("SELECT sql FROM sqlite_master WHERE type='table' AND name='research_activity'").Scan(&schema);err!=nil{return err}
 if !strings.Contains(schema,"'built_in'"){
 tx,e:=db.Begin();if e!=nil{return e};defer tx.Rollback()
 _,e=tx.Exec(`ALTER TABLE research_activity RENAME TO research_activity_old;
 CREATE TABLE research_activity(id INTEGER PRIMARY KEY,kind TEXT NOT NULL CHECK(kind IN ('llm','script','local_llm','built_in')),start_ms INTEGER NOT NULL,end_ms INTEGER NOT NULL);
 INSERT INTO research_activity SELECT id,kind,start_ms,end_ms FROM research_activity_old;
 DROP TABLE research_activity_old;
 CREATE INDEX research_activity_time ON research_activity(end_ms);`)
 if e!=nil{return e};return tx.Commit()
 }
 return nil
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
func(r *researchService) activityHistory(ctx context.Context,now int64)(researchActivityHistory,error){
 const bucket int64=60000
 const count=1440
 // Use a rolling 24-hour window, aligned to the current minute.
 // Include the current partial minute and preceding 1439 minutes.
 first:=now/bucket*bucket-(count-1)*bucket
 out:=researchActivityHistory{StartMS:first,BucketMS:bucket,LLM:make([]int64,count),LocalLLM:make([]int64,count),Script:make([]int64,count),BuiltIn:make([]int64,count)}
 add:=func(v researchActivityInterval){
 if v.StartMS<first{v.StartMS=first};if v.EndMS>now{v.EndMS=now}
 if v.EndMS<=v.StartMS{return}
 target:=out.LLM;switch v.Kind{case "script":target=out.Script;case "built_in":target=out.BuiltIn;case "local_llm":target=out.LocalLLM;case "llm":default:return}
 for i:=(v.StartMS-first)/bucket;i<count&&first+(i*bucket)<v.EndMS;i++{
 lo:=first+i*bucket;hi:=lo+bucket
 if lo<v.StartMS{lo=v.StartMS};if hi>v.EndMS{hi=v.EndMS}
 target[i]+=hi-lo;if target[i]>bucket{target[i]=bucket}
 }
 }
 rows,err:=r.db.QueryContext(ctx,"SELECT kind,start_ms,end_ms FROM research_activity WHERE end_ms>=? ORDER BY end_ms DESC LIMIT 4096",first)
 if err!=nil{return out,err}
 defer rows.Close()
 for rows.Next(){var v researchActivityInterval;if err=rows.Scan(&v.Kind,&v.StartMS,&v.EndMS);err!=nil{return out,err};add(v)}
 if err=rows.Err();err!=nil{return out,err}
 if r.activityKind!=""&&r.activityStart>0&&now>=r.activityStart{add(researchActivityInterval{r.activityKind,r.activityStart,now})}
 return out,nil
}
