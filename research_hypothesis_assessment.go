package main

import (
 "context"
 "database/sql"
 "encoding/json"
)

type hypothesisAssessment struct{
 HypothesisID int64 `json:"hypothesis_id"`
 Windows int `json:"windows"`
 Captures int `json:"captures"`
 Supporting int `json:"supporting_windows"`
 Contradictory int `json:"contradictory_windows"`
 State string `json:"state"`
 Note string `json:"note"`
}
func initHypothesisAssessment(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_hypothesis_assessment_windows(
 hypothesis_id INTEGER NOT NULL,capture_id INTEGER NOT NULL,first_frame INTEGER NOT NULL,last_frame INTEGER NOT NULL,
 decoded INTEGER NOT NULL,in_range INTEGER NOT NULL,changes INTEGER NOT NULL,classification TEXT NOT NULL,
 PRIMARY KEY(hypothesis_id,capture_id,first_frame,last_frame))`)
 return err
}
func(r *researchService) assessRangeWindow(ctx context.Context,objective int64,s hypothesisStatistics)error{
 if s.Decoded<30||s.Truncated||s.CaptureID<=0||s.FirstFrame<=0||s.LastFrame<s.FirstFrame{return nil}
 classification:="inconclusive"
 if s.InRange*100>=s.Decoded*95&&s.Changes>=3{classification="supporting"}
 if s.InRange*100<=s.Decoded*5{classification="contradictory"}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 var state string
 if err=tx.QueryRowContext(ctx,"SELECT state FROM research_objective_hypotheses WHERE id=? AND objective_id=?",s.HypothesisID,objective).Scan(&state);err!=nil{return err}
 if state=="validated"||state=="rejected"{return nil}
 var overlap,total int
 if err=tx.QueryRowContext(ctx,`SELECT EXISTS(SELECT 1 FROM research_hypothesis_assessment_windows WHERE hypothesis_id=? AND capture_id=? AND first_frame<=? AND last_frame>=?), (SELECT COUNT(*) FROM research_hypothesis_assessment_windows WHERE hypothesis_id=?)`,s.HypothesisID,s.CaptureID,s.LastFrame,s.FirstFrame,s.HypothesisID).Scan(&overlap,&total);err!=nil{return err}
 if overlap!=0||total>=64{return nil}
 if _,err=tx.ExecContext(ctx,"INSERT INTO research_hypothesis_assessment_windows VALUES(?,?,?,?,?,?,?,?)",s.HypothesisID,s.CaptureID,s.FirstFrame,s.LastFrame,s.Decoded,s.InRange,s.Changes,classification);err!=nil{return err}
 var bad,good int
 if err=tx.QueryRowContext(ctx,`SELECT COUNT(DISTINCT CASE WHEN classification='contradictory' THEN capture_id END),COUNT(CASE WHEN classification='supporting' THEN 1 END) FROM research_hypothesis_assessment_windows WHERE hypothesis_id=?`,s.HypothesisID).Scan(&bad,&good);err!=nil{return err}
 // Mark disputed, not rejected: two captures may share the same confounder.
 if bad>=2&&good==0&&state=="candidate"{if _,err=tx.ExecContext(ctx,"UPDATE research_objective_hypotheses SET state='disputed' WHERE id=?",s.HypothesisID);err!=nil{return err}}
 return tx.Commit()
}
func(r *researchService) hypothesisAssessments(ctx context.Context,objective int64)([]hypothesisAssessment,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT h.id,h.state,COUNT(w.capture_id),COUNT(DISTINCT w.capture_id),
 COALESCE(SUM(CASE WHEN w.classification='supporting' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN w.classification='contradictory' THEN 1 ELSE 0 END),0)
 FROM research_objective_hypotheses h LEFT JOIN research_hypothesis_assessment_windows w ON w.hypothesis_id=h.id
 WHERE (?=0 OR h.objective_id=?) GROUP BY h.id ORDER BY h.id DESC LIMIT 40`,objective,objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]hypothesisAssessment{}
 for rows.Next(){var a hypothesisAssessment;if err=rows.Scan(&a.HypothesisID,&a.State,&a.Windows,&a.Captures,&a.Supporting,&a.Contradictory);err!=nil{return nil,err};a.Note="Range fit does not establish identity; disputed interpretations require independent evidence.";out=append(out,a)}
 return out,rows.Err()
}
func(r *researchService) assessObjectiveResult(ctx context.Context,objective int64,kind string,result any)error{
 switch kind{
 case "sample":if s,ok:=result.(hypothesisStatistics);ok{return r.assessRangeWindow(ctx,objective,s)}
 case "compare":if c,ok:=result.(hypothesisComparison);ok{for _,s:=range c.Results{if err:=r.assessRangeWindow(ctx,objective,s);err!=nil{return err}}}
 }
 return nil
}
func(r *researchService) rejectedDefinition(ctx context.Context,objective int64,h passiveHypothesis)(bool,error){
 b,err:=json.Marshal(h);if err!=nil{return false,err};var n int
 err=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_objective_hypotheses WHERE objective_id=? AND definition=? AND state='rejected'",objective,string(b)).Scan(&n)
 return n>0,err
}
