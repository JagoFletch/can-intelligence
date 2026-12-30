package main

import (
 "context"
 "database/sql"
 "errors"
 "time"
)

type researchRun struct {
 ID int64 `json:"id"`
 CandidateID int64 `json:"candidate_id"`
 Stage string `json:"stage"`
 Since int64 `json:"since"`
}
func initResearchRuns(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_runs(
 id INTEGER PRIMARY KEY,candidate_id INTEGER NOT NULL,stage TEXT NOT NULL,
 since INTEGER NOT NULL, baseline_start INTEGER NOT NULL DEFAULT 0,
 action_start INTEGER NOT NULL DEFAULT 0, action_end INTEGER NOT NULL DEFAULT 0,
 finish_frame INTEGER NOT NULL DEFAULT 0);
 CREATE UNIQUE INDEX IF NOT EXISTS research_one_run ON research_runs((1)) WHERE stage IN ('prepare','baseline','action','settle');
 UPDATE research_runs SET stage='cancelled' WHERE stage IN ('prepare','baseline','action','settle');`)
 return err
}
func(r *researchService) activeRun(ctx context.Context)(*researchRun,error){
 var v researchRun
 err:=r.db.QueryRowContext(ctx,"SELECT id,candidate_id,stage,since FROM research_runs WHERE stage IN ('prepare','baseline','action','settle') LIMIT 1").Scan(&v.ID,&v.CandidateID,&v.Stage,&v.Since)
 if errors.Is(err,sql.ErrNoRows){return nil,nil};if err!=nil{return nil,err}
 return &v,nil
}
func(r *researchService) changeRun(ctx context.Context,id int64,action,expectedStage string)error{
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled{return errors.New("research disabled")}
 now:=time.Now().Unix()
 active,err:=r.activeRun(ctx);if err!=nil{return err}
 if action=="start"{
 if active!=nil{return errors.New("experiment already active")}
 mode,err:=readMileageMode();if err!=nil||mode!="VAN"{return errors.New("verified VAN mode required")}
 res,err:=r.db.ExecContext(ctx,"INSERT INTO research_runs(candidate_id,stage,since) SELECT id,'prepare',? FROM research_candidates WHERE id=? AND test<>''",now,id)
 if err!=nil{return err};if n,_:=res.RowsAffected();n!=1{return errors.New("experiment not found")}
 if r.cancel!=nil{r.cancel()};return nil
 }
 if active==nil||active.ID!=id{return errors.New("experiment not active")}
 if action=="cancel"{_,err=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='cancelled' WHERE id=?",id);return err}
 mode,err:=readMileageMode();if err!=nil||mode!="VAN"{return errors.New("verified VAN mode required")}
 if expectedStage!=active.Stage{return errors.New("experiment stage changed; refresh and try again")}
 if now-active.Since>300{return errors.New("experiment stage expired; cancel and restart")}
 if action!="next"{return errors.New("invalid action")}
 var frame int64
 if err=r.source.QueryRowContext(ctx,"SELECT COALESCE(MAX(id),0) FROM can_frames").Scan(&frame);err!=nil{return err}
 switch active.Stage{
 case "prepare":
 _,err=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='baseline',since=?,baseline_start=? WHERE id=?",now,frame,id)
 case "baseline":
 if now-active.Since<10{return errors.New("baseline requires ten seconds")}
 _,err=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='action',since=?,action_start=? WHERE id=?",now,frame,id)
 case "action":
 if now-active.Since<1{return errors.New("action too short")}
 _,err=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='settle',since=?,action_end=? WHERE id=?",now,frame,id)
 case "settle":
 if now-active.Since<10{return errors.New("settling requires ten seconds")}
 _,err=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='completed',since=?,finish_frame=? WHERE id=?",now,frame,id)
 }
 return err
}
