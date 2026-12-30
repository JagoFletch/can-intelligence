package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "strconv"
)

func initObjectiveExperiments(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_objective_experiments(
 candidate_id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,hypothesis_id INTEGER NOT NULL,
 template TEXT NOT NULL,UNIQUE(hypothesis_id,template));
 CREATE INDEX IF NOT EXISTS research_objective_experiment_lookup ON research_objective_experiments(objective_id,candidate_id);`)
 return err
}
// Fixed stationary tests only; no generated instructions or CAN transmissions.
func(r *researchService) suggestObjectiveExperiment(ctx context.Context,objective,hypothesis int64,template string)(researchExperiment,error){
 var out researchExperiment
 var signal,raw string
 if err:=r.db.QueryRowContext(ctx,`SELECT o.signal,h.definition FROM research_objective_hypotheses h
 JOIN research_objectives o ON o.id=h.objective_id JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 WHERE o.id=? AND h.id=? AND s.verification='retrieved'`,objective,hypothesis).Scan(&signal,&raw);err!=nil{return out,err}
 if template!="ignition"&&template!="stationary_baseline"&&!(signal=="Cruise control"&&template=="cruise_switch"){return out,errors.New("unsupported stationary test for objective")}
 var h passiveHypothesis
 if err:=json.Unmarshal([]byte(raw),&h);err!=nil{return out,err};if err:=h.validate();err!=nil{return out,err}
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||ctx.Err()!=nil{return out,errors.New("research unavailable")}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return out,err};defer tx.Rollback()
 var id int64
 err=tx.QueryRowContext(ctx,"SELECT candidate_id FROM research_objective_experiments WHERE hypothesis_id=? AND template=?",hypothesis,template).Scan(&id)
 if err==sql.ErrNoRows{
 // Legacy candidate row provides the existing GUI/run identity only.
 // Its raw field is a placeholder; linked evidence uses the full hypothesis.
 name:=signal+" (hypothesis "+strconv.FormatInt(hypothesis,10)+")"
 res,e:=tx.ExecContext(ctx,`INSERT INTO research_candidates(job_id,batch_id,interface,can_id,extended,dlc,start_bit,bit_length,name,test,summary,created_at)
 VALUES(0,0,?,?,?,?,0,1,?,?,?,datetime('now'))`,h.Interface,h.CANID,h.Extended,h.DLC,name,template,"Controlled observation of a source-linked hypothesis; not yet validated.")
 if e!=nil{return out,e};id,e=res.LastInsertId();if e!=nil{return out,e}
 _,err=tx.ExecContext(ctx,"INSERT INTO research_objective_experiments(candidate_id,objective_id,hypothesis_id,template) VALUES(?,?,?,?)",id,objective,hypothesis,template)
 }
 if err!=nil{return out,err}
 if err=tx.Commit();err!=nil{return out,err}
 return researchExperiment{ID:id,Name:signal,Summary:"Controlled observation; not yet validated.",Interface:h.Interface,CANID:h.CANID,Test:template,Instructions:researchTestTemplates[template]},nil
}
func(r *researchService) objectiveExperimentHistory(ctx context.Context,objective int64)([]map[string]any,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT x.candidate_id,x.hypothesis_id,x.template,COALESCE(v.id,0),COALESCE(v.stage,'suggested'),
 COALESCE(e.state,''),COALESCE(e.detail,''),COALESCE(e.evidence,'')
 FROM research_objective_experiments x LEFT JOIN research_runs v ON v.candidate_id=x.candidate_id
 LEFT JOIN research_run_evidence e ON e.run_id=v.id
 WHERE x.objective_id=? ORDER BY v.id DESC,x.candidate_id DESC LIMIT 6`,objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]map[string]any{}
 for rows.Next(){
 var candidate,hypothesis,run int64;var template,stage,state,detail,evidence string
 if err=rows.Scan(&candidate,&hypothesis,&template,&run,&stage,&state,&detail,&evidence);err!=nil{return nil,err}
 // Evidence contains bounded counts and phase variation, never raw frames.
 item:=map[string]any{"candidate_id":candidate,"hypothesis_id":hypothesis,"run_id":run,"template":template,"stage":stage,"evidence_state":state,"review":detail}
 if len(evidence)<=12000&&json.Valid([]byte(evidence)){item["evidence"]=json.RawMessage(evidence)}
 out=append(out,item)
 }
 return out,rows.Err()
}
