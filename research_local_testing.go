package main
import ("context";"database/sql";"encoding/json";"time")
func initLocalResearchTesting(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_local_trials(
 hypothesis_id INTEGER NOT NULL,capture_id INTEGER NOT NULL,first_frame INTEGER NOT NULL,last_frame INTEGER NOT NULL,
 PRIMARY KEY(hypothesis_id,capture_id,first_frame,last_frame));`)
 return err
}
// One bounded test per guarded cycle. No provider or raw frame export.
func(r *researchService) localHypothesisStep(parent context.Context)(bool,error){
 if r.source==nil{return false,nil}
 ctx,cancel:=context.WithTimeout(parent,5*time.Second);defer cancel()
 rows,err:=r.db.QueryContext(ctx,`SELECT h.id,h.objective_id,h.definition FROM research_objective_hypotheses h
 JOIN research_objectives o ON o.id=h.objective_id
 JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 WHERE h.state='candidate' AND s.verification='retrieved' AND o.state IN ('queued','researching','testing')
 AND (SELECT COUNT(*) FROM research_local_trials t WHERE t.hypothesis_id=h.id)<6
 ORDER BY (SELECT COUNT(*) FROM research_local_trials t WHERE t.hypothesis_id=h.id),
 o.priority DESC,h.id LIMIT 8`)
 if err!=nil{return false,err}
 type candidate struct{id,objective int64;h passiveHypothesis}
 var candidates []candidate
 for rows.Next(){var c candidate;var def string;if err=rows.Scan(&c.id,&c.objective,&def);err!=nil{rows.Close();return false,err};if json.Unmarshal([]byte(def),&c.h)==nil&&c.h.validate()==nil{candidates=append(candidates,c)}}
 err=rows.Err();rows.Close();if err!=nil{return false,err}
 for _,c:=range candidates{
 if ctx.Err()!=nil{return false,ctx.Err()}
 captures,err:=r.captureChoices(ctx,c.h.Interface,0);if err!=nil{return false,err}
 for _,cap:=range captures{
  width:=int64(8000);span:=cap.LastFrame-cap.FirstFrame+1
  if span<width{width=span}
  if width<30{continue}
  for _,start:=range []int64{cap.FirstFrame,cap.FirstFrame+(span-width)/2,cap.LastFrame-width+1}{
   end:=start+width-1
   var exists int
   err=r.db.QueryRowContext(ctx,`SELECT EXISTS(SELECT 1 FROM research_local_trials WHERE hypothesis_id=? AND capture_id=? AND first_frame<=? AND last_frame>=?) OR EXISTS(SELECT 1 FROM research_hypothesis_assessment_windows WHERE hypothesis_id=? AND capture_id=? AND first_frame<=? AND last_frame>=?)`,c.id,cap.ID,end,start,c.id,cap.ID,end,start).Scan(&exists)
   if err!=nil{return false,err};if exists!=0{continue}
   finish:=r.showOperation("Testing recorded CAN candidate locally",c.objective)
   q:=investigationQuery{Interface:c.h.Interface,CANID:c.h.CANID,Extended:c.h.Extended,CaptureID:cap.ID,FirstFrame:start,LastFrame:end,Limit:512}
   endActivity:=r.beginActivity("built_in");stats,e:=r.testPassiveHypothesis(ctx,c.objective,c.id,q);endActivity();finish()
   if e!=nil{return false,e}
   if err=r.assessRangeWindow(ctx,c.objective,stats);err!=nil{return false,err}
   request,_:=json.Marshal(objectiveDecision{Action:"sample",HypothesisID:c.id,Query:&q})
   result,_:=json.Marshal(stats)
   tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return false,err};defer tx.Rollback()
   if _,err=tx.ExecContext(ctx,"INSERT OR IGNORE INTO research_local_trials VALUES(?,?,?,?)",c.id,cap.ID,start,end);err!=nil{return false,err}
   if _,err=tx.ExecContext(ctx,"INSERT INTO research_objective_steps(objective_id,hypothesis_id,kind,request,result,state,day) VALUES(?,?,'sample',?,?,'completed',?)",c.objective,c.id,string(request),string(result),time.Now().UTC().Format("2006-01-02"));err!=nil{return false,err}
   return true,tx.Commit()
  }
 }
 }
 return false,nil
}
