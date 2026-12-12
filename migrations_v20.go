package main
import("database/sql";"fmt";"time")
func migrateToV20(db *sql.DB) error {
 tx,err:=db.Begin();if err!=nil{return fmt.Errorf("cannot begin baseline snapshot migration: %w",err)}
 rollback:=func(e error)error{_ = tx.Rollback();return e}
 _,err=tx.Exec(`CREATE TABLE activity_baseline_bits (
 session_id INTEGER NOT NULL REFERENCES activity_sessions(id) ON DELETE CASCADE,
 can_id INTEGER NOT NULL,is_extended INTEGER NOT NULL DEFAULT 0,start_bit INTEGER NOT NULL,
 baseline_value INTEGER NOT NULL,is_stable INTEGER NOT NULL,sample_count INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(session_id,can_id,is_extended,start_bit));
 CREATE INDEX idx_activity_baseline_session ON activity_baseline_bits(session_id);`)
 if err!=nil{return rollback(fmt.Errorf("cannot create baseline snapshot table: %w",err))}
 if _,err=tx.Exec(`INSERT INTO schema_version(version,applied_at) VALUES(20,?)`,time.Now().UTC().Format(time.RFC3339Nano));err!=nil{return rollback(fmt.Errorf("cannot record schema version 20: %w",err))}
 if err=tx.Commit();err!=nil{return fmt.Errorf("cannot commit baseline snapshot migration: %w",err)}
 return nil
}
