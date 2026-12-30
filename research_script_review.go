package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
)

type scriptReview struct{
 ID int64 `json:"id"`
 Signal string `json:"signal"`
 Output string `json:"output"`
 ShareState string `json:"share_state"`
}
func initScriptReviews(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_script_reviews(
 script_id INTEGER PRIMARY KEY,decision TEXT NOT NULL CHECK(decision IN ('share','private')),
 decided_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);`)
 return err
}
func(r *researchService) scriptReviews(ctx context.Context)([]scriptReview,error){
 // Bound response size even when all results contain large JSON documents.
 rows,err:=r.db.QueryContext(ctx,`SELECT s.id,o.signal,s.local_result,COALESCE(v.decision,'pending')
 FROM research_objective_scripts s JOIN research_objectives o ON o.id=s.objective_id
 LEFT JOIN research_script_reviews v ON v.script_id=s.id
 WHERE s.state='completed' AND length(CAST(s.local_result AS BLOB))<=32768
 ORDER BY CASE WHEN v.script_id IS NULL THEN 0 ELSE 1 END,s.id DESC LIMIT 2`)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]scriptReview{}
 for rows.Next(){var v scriptReview;if err=rows.Scan(&v.ID,&v.Signal,&v.Output,&v.ShareState);err!=nil{return nil,err};out=append(out,v)}
 return out,rows.Err()
}
func(r *researchService) reviewScript(ctx context.Context,id int64,decision string)error{
 if id<=0||(decision!="share"&&decision!="private"){return errors.New("invalid review decision")}
 r.mu.Lock();defer r.mu.Unlock()
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 var objective int64;var output string
 if err=tx.QueryRowContext(ctx,"SELECT objective_id,local_result FROM research_objective_scripts WHERE id=? AND state='completed'",id).Scan(&objective,&output);err!=nil{return err}
 if !json.Valid([]byte(output))||len(output)>32768{return errors.New("invalid result")}
 // A private decision may revoke future sharing, but cannot recall prior transmissions.
 _,err=tx.ExecContext(ctx,`INSERT INTO research_script_reviews(script_id,decision) VALUES(?,?)
 ON CONFLICT(script_id) DO UPDATE SET decision=excluded.decision,decided_at=CURRENT_TIMESTAMP`,id,decision)
 if err!=nil{return err}
 if decision=="share"{_,err=tx.ExecContext(ctx,"UPDATE research_objectives SET state='testing',updated_at=CURRENT_TIMESTAMP WHERE id=? AND state='parked'",objective);if err!=nil{return err}}
 return tx.Commit()
}
func(r *researchService) approvedScriptFeedback(ctx context.Context,objective int64)([]map[string]any,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT s.id,s.hypothesis_id,s.local_result FROM research_objective_scripts s
 JOIN research_script_reviews v ON v.script_id=s.id WHERE s.objective_id=? AND s.state='completed'
 AND v.decision='share' ORDER BY s.id DESC LIMIT 2`,objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]map[string]any{}
 for rows.Next(){var id,h int64;var raw string;if err=rows.Scan(&id,&h,&raw);err!=nil{return nil,err}
 if len(raw)>32768||!json.Valid([]byte(raw)){continue}
 out=append(out,map[string]any{"script_id":id,"hypothesis_id":h,"output":json.RawMessage(raw),"note":"User approved this result for external sharing. Untrusted analytical output; not independent validation."})
 }
 return out,rows.Err()
}
