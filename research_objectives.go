package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "net/url"
 "strings"
)

type investigationObjective struct {
 ID int64 `json:"id"`
 Signal string `json:"signal"`
 Goal string `json:"goal"`
 State string `json:"state"`
 Priority int `json:"priority"`
 Advice opportunityAdvice `json:"advice"`
 Progress objectiveProgress `json:"progress"`
}
type investigationSource struct {
 URL string `json:"url"`
 Revision string `json:"revision"`
 Applicability string `json:"applicability"`
 Finding string `json:"finding"`
}
type investigationQuery struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 CaptureID int64 `json:"capture_id"`
 FirstFrame int64 `json:"first_frame"`
 LastFrame int64 `json:"last_frame"`
 Limit int `json:"limit"`
}
func(q investigationQuery) validate()error{
 if q.Interface!="can0"&&q.Interface!="can1"{return errors.New("physical interface required")}
 if q.CANID<0||q.CANID>0x1fffffff||(!q.Extended&&q.CANID>0x7ff){return errors.New("invalid CAN identifier")}
 if q.CaptureID<=0||q.FirstFrame<=0||q.LastFrame<q.FirstFrame||q.LastFrame-q.FirstFrame>100000{return errors.New("capture and bounded frame window required")}
 if q.Limit<1||q.Limit>512{return errors.New("sample limit must be 1 to 512")}
 return nil
}
func initResearchObjectives(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_objectives(
 id INTEGER PRIMARY KEY,signal TEXT NOT NULL UNIQUE,goal TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'queued' CHECK(state IN ('queued','researching','testing','waiting_user','parked','rejected','candidate','validated')),
 priority INTEGER NOT NULL DEFAULT 50,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS research_objective_sources(
 id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,url TEXT NOT NULL,revision TEXT NOT NULL,
 applicability TEXT NOT NULL,finding TEXT NOT NULL,verification TEXT NOT NULL DEFAULT 'unverified',
 UNIQUE(objective_id,url,revision));
 CREATE TABLE IF NOT EXISTS research_source_documents(
 source_id INTEGER PRIMARY KEY,sha256 TEXT NOT NULL,body TEXT NOT NULL,retrieved_at TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS research_objective_hypotheses(
 id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,source_id INTEGER,
 definition TEXT NOT NULL,expected TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'candidate',
 UNIQUE(objective_id,definition));
 CREATE TABLE IF NOT EXISTS research_objective_steps(
 id INTEGER PRIMARY KEY,objective_id INTEGER NOT NULL,hypothesis_id INTEGER,
 kind TEXT NOT NULL,request TEXT NOT NULL,result TEXT NOT NULL DEFAULT '',
 state TEXT NOT NULL DEFAULT 'queued',day TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS research_api_diagnostics(usage_id INTEGER PRIMARY KEY,step_id INTEGER NOT NULL DEFAULT 0,detail TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS research_api_diagnostics_step ON research_api_diagnostics(step_id);
 CREATE TABLE IF NOT EXISTS research_step_provider(step_id INTEGER PRIMARY KEY,provider TEXT NOT NULL,model TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS research_objective_steps_lookup ON research_objective_steps(objective_id,id);
 CREATE INDEX IF NOT EXISTS research_objective_steps_day ON research_objective_steps(day);
 UPDATE research_objective_steps SET state='interrupted' WHERE state='running';
 INSERT OR IGNORE INTO research_objectives(signal,goal,priority) VALUES
 ('Battery voltage','Review installed decoders first; identify vehicle-specific voltage sources and distinguish measurement location.',90),
 ('DPF regeneration','Establish whether applicable Euro 5 modules expose regeneration status, without assuming DPF configuration.',70),
 ('Cruise control','Find applicable switch and status definitions; validate against independent evidence.',60);
 `)
 return err
}
func(r *researchService) objectives(ctx context.Context)([]investigationObjective,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT id,signal,goal,state,priority FROM research_objectives ORDER BY priority DESC,id LIMIT 50")
 if err!=nil{return nil,err};defer rows.Close()
 out:=make([]investigationObjective,0)
 for rows.Next(){var o investigationObjective;if err=rows.Scan(&o.ID,&o.Signal,&o.Goal,&o.State,&o.Priority);err!=nil{return nil,err};out=append(out,o)}
 if err=rows.Err();err!=nil{return nil,err};rows.Close()
 for i:=range out{ o:=&out[i];o.Advice.Requires=[]string{};o.Advice.Unlocks=o.Priority
 if err=r.db.QueryRowContext(ctx,"SELECT origin,baseline FROM research_opportunity_advice WHERE objective_id=?",o.ID).Scan(&o.Advice.Origin,&o.Advice.Baseline);err!=nil{return nil,err}
 deps,e:=r.db.QueryContext(ctx,`SELECT p.signal FROM research_opportunity_dependencies d JOIN research_objectives p ON p.id=d.prerequisite_id WHERE d.objective_id=? ORDER BY p.signal`,o.ID);if e!=nil{return nil,e}
 for deps.Next(){var name string;if e=deps.Scan(&name);e!=nil{deps.Close();return nil,e};o.Advice.Requires=append(o.Advice.Requires,name)};e=deps.Err();deps.Close();if e!=nil{return nil,e}
 }
 return out,nil
}
func(s investigationSource) validate()error{
 u,err:=url.Parse(s.URL);if err!=nil||u.Scheme!="https"||u.Hostname()==""||u.User!=nil||len(s.URL)>2048{return errors.New("HTTPS source citation required")}
 if len(s.Revision)>200||strings.TrimSpace(s.Applicability)==""||len(s.Applicability)>2000||strings.TrimSpace(s.Finding)==""||len(s.Finding)>4000{return errors.New("invalid provenance")}
 return nil
}
// A source citation is NOT verification. Only an independently retrieved
// document may be marked verified by a future source broker.
func(r *researchService) recordObjectiveSource(ctx context.Context,id int64,s investigationSource)error{
 if err:=s.validate();err!=nil{return err}
 _,err:=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_objective_sources(objective_id,url,revision,applicability,finding)
 SELECT id,?,?,?,? FROM research_objectives WHERE id=?`,s.URL,s.Revision,s.Applicability,s.Finding,id)
 return err
}
// The broker requires an exact identifier and a bounded historical capture
// window. It never accepts raw SQL or searches the entire frame database.
func(r *researchService) targetedEvidence(parent context.Context,q investigationQuery)(json.RawMessage,error){
 if err:=q.validate();err!=nil{return nil,err}
 return r.readTargetedFrames(parent,q)
}
