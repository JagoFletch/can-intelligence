package main

import (
 "context"
 "database/sql"
 "errors"
 "math"
 "strconv"
 "strings"
)

type objectiveObservation struct{
 ID int64 `json:"id"`
 ObjectiveID int64 `json:"objective_id"`
 Kind string `json:"kind"`
 Question string `json:"question"`
 State string `json:"state"`
 Answer string `json:"answer,omitempty"`
 Share bool `json:"share"`
}
var observationQuestions=map[string]string{
 "battery_voltage":"If you already have a safe independent battery voltage measurement with the engine and ignition off, enter it in volts. Otherwise select Not available. Do not measure while driving.",
 "cruise_equipped":"Does the van have cruise control controls fitted?",
 "dpf_equipped":"Do you know independently whether the van has a diesel particulate filter fitted?",
}
var observationSignals=map[string]string{"battery_voltage":"Battery voltage","cruise_equipped":"Cruise control","dpf_equipped":"DPF regeneration"}
func initResearchObservations(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_observations(
 id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,hypothesis_id INTEGER NOT NULL DEFAULT 0,
 kind TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'pending',answer TEXT NOT NULL DEFAULT '',
 share INTEGER NOT NULL DEFAULT 0,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 answered_at TEXT,UNIQUE(objective_id,kind));
 CREATE INDEX IF NOT EXISTS research_observations_pending ON research_observations(state,id);`)
 return err
}
func(r *researchService) requestObservation(ctx context.Context,objective,hypothesis int64,kind string)(objectiveObservation,error){
 var out objectiveObservation
 question,ok:=observationQuestions[kind];if !ok{return out,errors.New("unsupported observation")}
 var signal string
 if err:=r.db.QueryRowContext(ctx,"SELECT signal FROM research_objectives WHERE id=?",objective).Scan(&signal);err!=nil{return out,err}
 if signal!=observationSignals[kind]{return out,errors.New("observation does not match objective")}
 if hypothesis!=0{
 var n int
 if err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_objective_hypotheses WHERE id=? AND objective_id=?",hypothesis,objective).Scan(&n);err!=nil{return out,err}
 if n!=1{return out,errors.New("hypothesis not found")}
 }
 if kind=="battery_voltage"&&hypothesis==0{return out,errors.New("voltage hypothesis required")}
 _,err:=r.db.ExecContext(ctx,"INSERT OR IGNORE INTO research_observations(objective_id,hypothesis_id,kind) VALUES(?,?,?)",objective,hypothesis,kind)
 if err!=nil{return out,err}
 err=r.db.QueryRowContext(ctx,"SELECT id,state FROM research_observations WHERE objective_id=? AND kind=?",objective,kind).Scan(&out.ID,&out.State)
 if err!=nil{return out,err};if out.State!="pending"{return out,errors.New("observation already resolved")}
 out.ObjectiveID=objective;out.Kind=kind;out.Question=question
 return out,nil
}
func(r *researchService) pendingObservations(ctx context.Context)([]objectiveObservation,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT id,objective_id,kind,state FROM research_observations WHERE state='pending' ORDER BY id LIMIT 30")
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]objectiveObservation{}
 for rows.Next(){var o objectiveObservation;if err=rows.Scan(&o.ID,&o.ObjectiveID,&o.Kind,&o.State);err!=nil{return nil,err};o.Question=observationQuestions[o.Kind];out=append(out,o)}
 return out,rows.Err()
}
func(r *researchService) answerObservation(ctx context.Context,id int64,answer string,share bool)error{
 r.mu.Lock();defer r.mu.Unlock()
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 var objective int64;var kind string
 if err=tx.QueryRowContext(ctx,"SELECT objective_id,kind FROM research_observations WHERE id=? AND state='pending'",id).Scan(&objective,&kind);err!=nil{return err}
 answer=strings.TrimSpace(answer)
 if answer!="unavailable"{
 if kind=="battery_voltage"{v,e:=strconv.ParseFloat(answer,64);if e!=nil||math.IsNaN(v)||math.IsInf(v,0)||v<0||v>20{return errors.New("enter a voltage between 0 and 20 V or unavailable")};answer=strconv.FormatFloat(v,'f',2,64)
 }else if answer!="yes"&&answer!="no"{return errors.New("select yes, no or unavailable")}
 }
 if _,err=tx.ExecContext(ctx,"UPDATE research_observations SET state='answered',answer=?,share=?,answered_at=datetime('now') WHERE id=?",answer,share,id);err!=nil{return err}
 if _,err=tx.ExecContext(ctx,"UPDATE research_objectives SET state='testing',updated_at=datetime('now') WHERE id=? AND state='waiting_user'",objective);err!=nil{return err}
 return tx.Commit()
}
func(r *researchService) observationContext(ctx context.Context,objective int64)([]map[string]string,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT kind,answer,share FROM research_observations WHERE objective_id=? AND state='answered' ORDER BY id LIMIT 10",objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]map[string]string{}
 for rows.Next(){var kind,answer string;var share bool;if err=rows.Scan(&kind,&answer,&share);err!=nil{return nil,err};if !share{answer="Answered locally; value not authorised for external sharing"};out=append(out,map[string]string{"kind":kind,"answer":answer,"note":"User observation, not independent time-aligned validation."})}
 return out,rows.Err()
}
