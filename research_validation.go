package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "math"
 "sort"
 "time"
)

const voltageTolerance=0.25

type independentValidation struct {
 HypothesisID int64 `json:"hypothesis_id"`
 Measurements int `json:"measurements"`
 Captures int `json:"captures"`
 Passed int `json:"passed"`
 ReferenceSpan float64 `json:"reference_span"`
 Eligible bool `json:"eligible"`
 Note string `json:"note"`
}
func initResearchValidation(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_independent_measurements(
 id INTEGER PRIMARY KEY,hypothesis_id INTEGER NOT NULL,capture_id INTEGER NOT NULL,
 first_frame INTEGER NOT NULL,last_frame INTEGER NOT NULL,reference REAL NOT NULL,
 decoded REAL NOT NULL,samples INTEGER NOT NULL,max_error REAL NOT NULL,
 measured_at TEXT NOT NULL, UNIQUE(hypothesis_id,capture_id,last_frame));
 CREATE INDEX IF NOT EXISTS research_measurement_hypothesis ON research_independent_measurements(hypothesis_id,id);`)
 return err
}
// Called only by explicit user action; never exposed as an LLM tool.
// The reference is a user-reported independently measured stable voltage.
func(r *researchService) recordVoltageReference(parent context.Context,id int64,reference float64)(independentValidation,error){
 var out independentValidation
 if id<=0||math.IsNaN(reference)||math.IsInf(reference,0)||reference<9||reference>16{return out,errors.New("enter independently measured voltage between 9 and 16 V")}
 ctx,cancel:=context.WithTimeout(parent,3*time.Second);defer cancel()
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled{return out,errors.New("research disabled")}
 var definition,signal string
 err:=r.db.QueryRowContext(ctx,`SELECT h.definition,o.signal FROM research_objective_hypotheses h
 JOIN research_objectives o ON o.id=h.objective_id
 JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 WHERE h.id=? AND s.verification='retrieved'`,id).Scan(&definition,&signal)
 if err!=nil{return out,err}
 var h passiveHypothesis
 if err=json.Unmarshal([]byte(definition),&h);err!=nil{return out,err}
 if err=h.validate();err!=nil{return out,err}
 if signal!="Battery voltage"||h.Unit!="V"{return out,errors.New("only voltage hypotheses supported by this reference test")}
 // Bounded tail lookup; no chronological backfill and no CAN transmission.
 var last int64
 if err=r.source.QueryRowContext(ctx,"SELECT COALESCE(MAX(id),0) FROM can_frames").Scan(&last);err!=nil{return out,err}
 rows,err:=r.source.QueryContext(ctx,`SELECT id,capture_id,timestamp,data FROM can_frames NOT INDEXED
 WHERE id>? AND id<=? AND interface=? AND can_id=? AND is_extended=? AND dlc=?
 AND is_remote=0 AND is_error=0 AND length(data)>=dlc
 ORDER BY id DESC LIMIT 128`,last-10000,last,h.Interface,h.CANID,h.Extended,h.DLC)
 if err!=nil{return out,err}
 now:=time.Now().UTC()
 var capture,first,end int64
 values:=make([]float64,0,128)
 maxError:=0.0
 for rows.Next(){
 var frame int64;var capID sql.NullInt64;var timestamp string;var data []byte
 if err=rows.Scan(&frame,&capID,&timestamp,&data);err!=nil{rows.Close();return out,err}
 t,e:=time.Parse(time.RFC3339Nano,timestamp);if e!=nil{rows.Close();return out,e}
 age:=now.Sub(t);if age<0||age>3*time.Second{continue}
 if !capID.Valid||capID.Int64<=0||(capture!=0&&capture!=capID.Int64){rows.Close();return out,errors.New("capture changed")}
 capture=capID.Int64
 v,ok:=h.decode(data[:h.DLC]);if !ok{continue}
 if len(values)==0{end=frame};first=frame
 values=append(values,v);maxError=math.Max(maxError,math.Abs(v-reference))
 }
 err=rows.Err();rows.Close();if err!=nil{return out,err}
 if len(values)<5{return out,errors.New("insufficient fresh target messages; keep measurement stable and check capture")}
 var active bool
 if err=r.source.QueryRowContext(ctx,"SELECT ended_at IS NULL FROM captures WHERE id=? AND interface=?",capture,h.Interface).Scan(&active);err!=nil||!active{return out,errors.New("active physical capture required")}
 sort.Float64s(values)
 median:=values[len(values)/2]
 // Record failures as well as successes; subsequent success cannot erase them.
 _,err=r.db.ExecContext(ctx,`INSERT INTO research_independent_measurements(hypothesis_id,capture_id,first_frame,last_frame,reference,decoded,samples,max_error,measured_at)
 VALUES(?,?,?,?,?,?,?,?,?)`,id,capture,first,end,reference,median,len(values),maxError,now.Format(time.RFC3339Nano))
 if err!=nil{return out,err}
 return r.voltageValidation(ctx,id)
}
func(r *researchService) voltageValidation(ctx context.Context,id int64)(independentValidation,error){
 out:=independentValidation{HypothesisID:id,Note:"User-reported independent reference; requires at least three non-overlapping observations across two captures, at least 0.5 V variation, and every sample within 0.25 V. Eligibility is not automatic publication."}
 var lo,hi sql.NullFloat64
 err:=r.db.QueryRowContext(ctx,`SELECT COUNT(*),COUNT(DISTINCT capture_id),COALESCE(SUM(CASE WHEN max_error<=? THEN 1 ELSE 0 END),0),MIN(reference),MAX(reference)
 FROM research_independent_measurements WHERE hypothesis_id=?`,voltageTolerance,id).Scan(&out.Measurements,&out.Captures,&out.Passed,&lo,&hi)
 if err!=nil{return out,err}
 if lo.Valid&&hi.Valid{out.ReferenceSpan=hi.Float64-lo.Float64}
 var overlap int
 err=r.db.QueryRowContext(ctx,`SELECT EXISTS(SELECT 1 FROM research_independent_measurements a JOIN research_independent_measurements b
 ON a.hypothesis_id=b.hypothesis_id AND a.capture_id=b.capture_id AND a.id<b.id
 AND a.first_frame<=b.last_frame AND b.first_frame<=a.last_frame WHERE a.hypothesis_id=?)`,id).Scan(&overlap)
 if err!=nil{return out,err}
 out.Eligible=out.Measurements>=3&&out.Captures>=2&&out.Passed==out.Measurements&&out.ReferenceSpan>=0.5&&overlap==0
 return out,nil
}
