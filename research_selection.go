package main

import (
 "context"
 "database/sql"
 "errors"
)

func initResearchSelection(db *sql.DB) error {
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_selection (
 id INTEGER PRIMARY KEY CHECK(id=1), objective_id INTEGER NOT NULL DEFAULT 0);
 INSERT OR IGNORE INTO research_selection VALUES(1,0);`)
 if err!=nil{return err}
 _,err=db.Exec(`CREATE TABLE IF NOT EXISTS research_step_rationale(step_id INTEGER PRIMARY KEY,reason TEXT NOT NULL)`)
 return err
}

// Selection is a separate durable preference, not an objective's evidence state.
// Zero means no investigation is authorised; previous evidence is preserved.
func(r *researchService) selectObjective(ctx context.Context,id int64)error{
 r.mu.Lock();defer r.mu.Unlock()
 if id<0{return errors.New("Invalid investigation")}
 if r.cancel!=nil{return errors.New("Wait for the current bounded step to finish, or disable automatic discovery first")}
 if run,err:=r.activeRun(ctx);err!=nil{return err}else if run!=nil{return errors.New("Finish or cancel the controlled experiment first")}
 if id!=0{
 var n int
 if err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_objectives WHERE id=? AND state IN ('queued','researching','testing','waiting_user','parked','candidate')",id).Scan(&n);err!=nil{return err}
 if n!=1{return errors.New("Investigation unavailable")}
 }
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 if _,err=tx.ExecContext(ctx,"UPDATE research_selection SET objective_id=? WHERE id=1",id);err!=nil{return err}
 if id!=0{
 if _,err=tx.ExecContext(ctx,"UPDATE research_objectives SET state='researching',updated_at=datetime('now') WHERE id=? AND state IN ('parked','candidate')",id);err!=nil{return err}
 }
 return tx.Commit()
}

type objectiveHistoryItem struct{
 Reason string `json:"reason,omitempty"`
 ID int64 `json:"id"`
 ObjectiveID int64 `json:"objective_id"`
 Kind string `json:"kind"`
 State string `json:"state"`
 Result string `json:"result"`
 CreatedAt string `json:"created_at"`
}
func(r *researchService) recentObjectiveHistory(ctx context.Context)([]objectiveHistoryItem,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT s.id,s.objective_id,s.kind,s.state,substr(s.result,1,600),s.created_at,COALESCE(r.reason,'') FROM research_objective_steps s LEFT JOIN research_step_rationale r ON r.step_id=s.id ORDER BY s.id DESC LIMIT 12")
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]objectiveHistoryItem{}
 for rows.Next(){var s objectiveHistoryItem;if err=rows.Scan(&s.ID,&s.ObjectiveID,&s.Kind,&s.State,&s.Result,&s.CreatedAt,&s.Reason);err!=nil{return nil,err};out=append(out,s)}
 return out,rows.Err()
}
