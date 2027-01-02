package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "os"
 "strings"
 "time"
)

type objectiveScriptRequest struct {
 HypothesisID int64 `json:"hypothesis_id"`
 Query investigationQuery `json:"query"`
 Script string `json:"script"`
}
type objectiveScriptStatus struct{
 ID int64 `json:"id"`
 HypothesisID int64 `json:"hypothesis_id"`
 State string `json:"state"`
 Note string `json:"note"`
}
func initObjectiveScripts(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_objective_scripts(
 id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,hypothesis_id INTEGER NOT NULL,
 request TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'queued' CHECK(state IN ('queued','running','completed','failed','interrupted')),
 local_result TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE(objective_id,request));
 CREATE TABLE IF NOT EXISTS research_script_diagnostics(script_id INTEGER PRIMARY KEY,category TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS research_objective_scripts_state ON research_objective_scripts(state,id);
 CREATE INDEX IF NOT EXISTS research_objective_scripts_hypothesis ON research_objective_scripts(hypothesis_id,state);
 UPDATE research_objective_scripts SET state='interrupted' WHERE state='running';`)
 return err
}
func(r *researchService) scriptHypothesis(ctx context.Context,objective,id int64,q investigationQuery)(passiveHypothesis,error){
 var h passiveHypothesis
 if err:=q.validate();err!=nil{return h,err}
 var raw string
 err:=r.db.QueryRowContext(ctx,`SELECT h.definition FROM research_objective_hypotheses h
 JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=h.objective_id
 WHERE h.id=? AND h.objective_id=? AND s.verification='retrieved'`,id,objective).Scan(&raw)
 if err!=nil{return h,err}
 if err=json.Unmarshal([]byte(raw),&h);err!=nil{return h,err}
 if err=h.validate();err!=nil{return h,err}
 if q.Interface!=h.Interface||q.CANID!=h.CANID||q.Extended!=h.Extended{return h,errors.New("query does not match hypothesis")}
 return h,nil
}
func(r *researchService) enqueueObjectiveScript(ctx context.Context,objective int64,req objectiveScriptRequest)(objectiveScriptStatus,error){
 var out objectiveScriptStatus
 if os.Getenv("CAN_RESEARCH_IMAGE")==""{return out,errors.New("isolated analysis environment not configured")}
 if len(req.Script)>16384||strings.TrimSpace(req.Script)==""{return out,errors.New("invalid script")}
 if _,err:=r.scriptHypothesis(ctx,objective,req.HypothesisID,req.Query);err!=nil{return out,err}
 raw,err:=json.Marshal(req);if err!=nil{return out,err}
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||ctx.Err()!=nil{return out,errors.New("research unavailable")}
 res,err:=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_objective_scripts(objective_id,hypothesis_id,request)
 SELECT ?,?,? WHERE (SELECT COUNT(*) FROM research_objective_scripts WHERE state IN ('queued','running'))<10
 AND ((SELECT max_executions FROM research_execution_policy WHERE id=1)=0 OR
 (SELECT COUNT(*) FROM research_objective_scripts WHERE hypothesis_id=?)<(SELECT max_executions FROM research_execution_policy WHERE id=1))`,objective,req.HypothesisID,string(raw),req.HypothesisID)
 if err!=nil{return out,err}
 n,err:=res.RowsAffected();if err!=nil{return out,err};if n!=1{return out,errors.New("duplicate script or execution allowance reached")}
 out.ID,err=res.LastInsertId();out.HypothesisID=req.HypothesisID;out.State="queued";out.Note="Local analysis queued; output is not independent validation."
 return out,err
}
func(r *researchService) objectiveScriptStatuses(ctx context.Context,objective int64)([]objectiveScriptStatus,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT id,hypothesis_id,state FROM research_objective_scripts WHERE objective_id=? ORDER BY id DESC LIMIT 10",objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]objectiveScriptStatus{}
 for rows.Next(){var s objectiveScriptStatus;if err=rows.Scan(&s.ID,&s.HypothesisID,&s.State);err!=nil{return nil,err};s.Note="Script output remains local; do not infer a discovery from execution success.";out=append(out,s)}
 return out,rows.Err()
}
func(r *researchService) runObjectiveScript(parent context.Context,executor researchExecutor)(bool,error){
 r.mu.Lock()
 if !r.enabled{r.mu.Unlock();return false,nil}
 if active,err:=r.activeRun(parent);err!=nil||active!=nil{r.mu.Unlock();return false,err}
 ctx,cancel:=context.WithTimeout(parent,30*time.Second)
 var id,objective int64;var raw string
 err:=r.db.QueryRowContext(ctx,"SELECT s.id,s.objective_id,s.request FROM research_objective_scripts s JOIN research_objectives o ON o.id=s.objective_id JOIN research_objective_hypotheses h ON h.id=s.hypothesis_id AND h.objective_id=o.id WHERE s.state='queued' AND o.state IN ('queued','researching','testing') AND h.state='candidate' ORDER BY CASE WHEN o.id=(SELECT objective_id FROM research_selection WHERE id=1) THEN 0 ELSE 1 END,o.priority DESC,s.id LIMIT 1").Scan(&id,&objective,&raw)
 if err!=nil{cancel();r.mu.Unlock();if errors.Is(err,sql.ErrNoRows){return false,nil};return true,err}
 // Recheck the execution allowance if the setting changed after queuing.
 var allowed bool
 err=r.db.QueryRowContext(ctx,`SELECT (SELECT max_executions FROM research_execution_policy WHERE id=1)=0 OR
 (SELECT COUNT(*) FROM research_objective_scripts a WHERE a.hypothesis_id=b.hypothesis_id AND a.id<=b.id)<=(SELECT max_executions FROM research_execution_policy WHERE id=1)
 FROM research_objective_scripts b WHERE b.id=?`,id).Scan(&allowed)
 if err!=nil{cancel();r.mu.Unlock();return true,err}
 if !allowed{_,err=r.db.ExecContext(ctx,"UPDATE research_objective_scripts SET state='interrupted' WHERE id=?",id);cancel();r.mu.Unlock();return true,err}
 _,err=r.db.ExecContext(ctx,"UPDATE research_objective_scripts SET state='running' WHERE id=?",id)
 if err!=nil{cancel();r.mu.Unlock();return true,err}
 r.cancel=cancel;r.state="analysing";r.mu.Unlock()
 defer func(){cancel();r.mu.Lock();r.cancel=nil;if r.enabled{r.state="gathering"};r.mu.Unlock()}()
 var req objectiveScriptRequest
 var output json.RawMessage
 attempted:=false
 if err=json.Unmarshal([]byte(raw),&req);err==nil{
 var h passiveHypothesis
 h,err=r.scriptHypothesis(ctx,objective,req.HypothesisID,req.Query)
 if err==nil{
 var evidence json.RawMessage
 evidence,err=r.targetedEvidence(ctx,req.Query)
 if err==nil{
 var data struct{Frames []researchFrame `json:"frames"`;Truncated bool `json:"truncated"`}
 err=json.Unmarshal(evidence,&data)
 if err==nil{
 // Remove capture identifiers, absolute times and frame IDs. Keep only
 // candidate payloads and relative timing for local analysis.
 type sample struct{ Data string `json:"data_hex"`; Seconds float64 `json:"seconds"`; DLC int `json:"dlc"` }
 samples:=make([]sample,0,len(data.Frames));var base time.Time
 for _,f:=range data.Frames{t,e:=time.Parse(time.RFC3339Nano,f.Timestamp);if e!=nil{continue};if base.IsZero(){base=t};samples=append(samples,sample{f.Data,t.Sub(base).Seconds(),f.DLC})}
 if len(samples)==0{err=errors.New("no usable evidence")}else{
 input,e:=json.Marshal(map[string]any{"hypothesis":h,"samples":samples,"truncated":data.Truncated})
 if e!=nil{err=e}else{attempted=true;endActivity:=r.beginActivity("script");output,err=executor.execute(ctx,req.Script,input);endActivity()}
 }
 }
 }
 }
 }
 state,local:="completed",string(output)
 if err!=nil||!json.Valid(output){state="failed";local=""}
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||parent.Err()!=nil||ctx.Err()==context.Canceled{state="interrupted";local=""}
 finish,done:=context.WithTimeout(context.Background(),2*time.Second);defer done()
 category:=researchScriptCategory(state,attempted,err)
 tx,saveErr:=r.db.BeginTx(finish,nil);if saveErr!=nil{return true,saveErr};defer tx.Rollback()
 if _,saveErr=tx.ExecContext(finish,"UPDATE research_objective_scripts SET state=?,local_result=? WHERE id=?",state,local,id);saveErr!=nil{return true,saveErr}
 if _,saveErr=tx.ExecContext(finish,"INSERT OR REPLACE INTO research_script_diagnostics VALUES(?,?)",id,category);saveErr!=nil{return true,saveErr}
 return true,tx.Commit()
}
