package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "fmt"
 "strings"
)

// Only fixed, stationary, non-actuation experiment templates are presented.
// The model cannot supply arbitrary instructions or execute a vehicle test.
type researchCandidate struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 StartBit int `json:"start_bit"`
 BitLength int `json:"bit_length"`
 Name string `json:"name"`
 Test string `json:"test"`
}

type researchExperiment struct {
 ID int64 `json:"id"`
 Name string `json:"name"`
 Summary string `json:"summary"`
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Test string `json:"test"`
 Instructions []string `json:"instructions"`
 Completed bool `json:"completed"`
}

var researchTestTemplates=map[string][]string{
 "cruise_switch":{"Park safely, select neutral, apply the parking brake and keep the engine off.","With ignition on, leave cruise control buttons untouched during baseline.","While stationary, press and release the cruise control on/off button three times, if fitted. Do not start the engine or drive.","Leave controls unchanged during settling."},
 "stationary_baseline":{"Park safely, select neutral, apply the parking brake and switch off the engine.","Keep all controls unchanged for 30 seconds."},
 "clutch":{"Park safely, select neutral, apply the parking brake and keep the engine off.","With ignition on, leave the clutch untouched for 10 seconds.","Press and release the clutch three times, slowly.","Leave all controls untouched for 10 seconds."},
 "driver_door":{"Park safely, switch off the engine and apply the parking brake.","Leave the driver's door closed for 10 seconds.","If safe to do so, open and close the driver's door three times.","Leave the door closed for 10 seconds."},
 "ignition":{"Park safely, select neutral and apply the parking brake.","Keep the engine off throughout.","Observe ignition off, accessory (if available), and ignition on; hold each state for 10 seconds. Do not crank the engine."},
}
func (c researchCandidate) validate()error{
 if c.Interface!="can0"&&c.Interface!="can1"{return errors.New("invalid candidate interface")}
 if c.CANID<0||c.CANID>0x1fffffff||(!c.Extended&&c.CANID>0x7ff)||c.DLC<1||c.DLC>8||c.StartBit<0||c.StartBit>=c.DLC*8||c.BitLength<1||c.BitLength>c.DLC*8-c.StartBit{return errors.New("invalid candidate field")}
 if strings.TrimSpace(c.Name)==""||len(c.Name)>100{return errors.New("invalid candidate name")}
 if c.Test!="" {if _,ok:=researchTestTemplates[c.Test];!ok{return errors.New("unsupported experiment template")}}
 return nil
}
func initResearchCandidates(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_candidates (
 id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, batch_id INTEGER NOT NULL,
 interface TEXT NOT NULL,can_id INTEGER NOT NULL,extended INTEGER NOT NULL,dlc INTEGER NOT NULL,
 start_bit INTEGER NOT NULL,bit_length INTEGER NOT NULL,name TEXT NOT NULL,test TEXT NOT NULL,
 summary TEXT NOT NULL, created_at TEXT NOT NULL,
 UNIQUE(interface,can_id,extended,dlc,start_bit,bit_length,name,test));
 `)
 return err
}
func(r *researchService) candidateObserved(ctx context.Context,batch int64,c researchCandidate)error{
 if err:=c.validate();err!=nil{return err}
 var summary string
 if err:=r.db.QueryRowContext(ctx,"SELECT summary FROM research_batches WHERE id=?",batch).Scan(&summary);err!=nil{return err}
 var profiles []researchProfile
 if err:=json.Unmarshal([]byte(summary),&profiles);err!=nil{return err}
 for _,p:=range profiles{if p.Interface==c.Interface&&p.CANID==c.CANID&&p.Extended==c.Extended&&p.DLC==c.DLC{return nil}}
 return fmt.Errorf("candidate message not observed in source batch")
}
func persistResearchCandidate(ctx context.Context,tx *sql.Tx,job,batch int64,c researchCandidate,summary string)error{
 _,err:=tx.ExecContext(ctx,`INSERT OR IGNORE INTO research_candidates(job_id,batch_id,interface,can_id,extended,dlc,start_bit,bit_length,name,test,summary,created_at)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,datetime('now'))`,job,batch,c.Interface,c.CANID,c.Extended,c.DLC,c.StartBit,c.BitLength,strings.TrimSpace(c.Name),c.Test,summary)
 return err
}
func(r *researchService) experiments(ctx context.Context)([]researchExperiment,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT c.id,c.name,c.summary,c.interface,c.can_id,c.test,EXISTS(SELECT 1 FROM research_runs r WHERE r.candidate_id=c.id AND r.stage='completed') FROM research_candidates c WHERE c.test<>'' ORDER BY c.id DESC LIMIT 30")
 if err!=nil{return nil,err};defer rows.Close()
 out:=make([]researchExperiment,0)
 for rows.Next(){var e researchExperiment
 if err=rows.Scan(&e.ID,&e.Name,&e.Summary,&e.Interface,&e.CANID,&e.Test,&e.Completed);err!=nil{return nil,err}
 if steps,ok:=researchTestTemplates[e.Test];ok{e.Instructions=steps;out=append(out,e)}
 }
 return out,rows.Err()
}
