package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "fmt"
)

type validatedResearchDecoder struct{
 ID string `json:"id"`
 Name string `json:"name"`
 HypothesisID int64 `json:"hypothesis_id"`
 Definition passiveHypothesis `json:"definition"`
 SourceURL string `json:"source_url"`
 SourceRevision string `json:"source_revision"`
 SourceDigest string `json:"source_digest"`
 Evidence independentValidation `json:"evidence"`
}
type researchValidationCandidate struct{
 Name string `json:"name"`
 Definition passiveHypothesis `json:"definition"`
 Validation independentValidation `json:"validation"`
 Registered bool `json:"registered"`
}
func initResearchRegistry(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_decoder_registry(
 id TEXT PRIMARY KEY,hypothesis_id INTEGER NOT NULL UNIQUE,objective_id INTEGER NOT NULL UNIQUE,
 definition TEXT NOT NULL,registered_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);`)
 return err
}
func(r *researchService) validationCandidates(ctx context.Context)([]researchValidationCandidate,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT h.id,o.signal,h.definition,EXISTS(SELECT 1 FROM research_decoder_registry d WHERE d.hypothesis_id=h.id)
 FROM research_objective_hypotheses h JOIN research_objectives o ON o.id=h.objective_id
 JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 WHERE o.signal='Battery voltage' AND s.verification='retrieved' ORDER BY h.id DESC LIMIT 12`)
 if err!=nil{return nil,err}
 out:=[]researchValidationCandidate{}
 for rows.Next(){var c researchValidationCandidate;var id int64;var raw string
 if err=rows.Scan(&id,&c.Name,&raw,&c.Registered);err!=nil{rows.Close();return nil,err}
 if json.Unmarshal([]byte(raw),&c.Definition)!=nil||c.Definition.validate()!=nil||c.Definition.Unit!="V"{continue}
 c.Validation.HypothesisID=id;out=append(out,c)
 }
 err=rows.Err();rows.Close();if err!=nil{return nil,err}
 for i:=range out{out[i].Validation,err=r.voltageValidation(ctx,out[i].Validation.HypothesisID);if err!=nil{return nil,err}}
 return out,nil
}
// Only compiled validation criteria can promote a hypothesis. The LLM
// cannot write to this registry or bypass the independent evidence gate.
func(r *researchService) registerValidatedDecoder(ctx context.Context,id int64)error{
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled{return errors.New("research disabled")}
 v,err:=r.voltageValidation(ctx,id);if err!=nil{return err};if !v.Eligible{return errors.New("independent validation criteria not met")}
 var d validatedResearchDecoder;var objective int64;var raw string
 err=r.db.QueryRowContext(ctx,`SELECT o.id,o.signal,h.definition,s.url,s.revision,doc.sha256
 FROM research_objective_hypotheses h JOIN research_objectives o ON o.id=h.objective_id
 JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 JOIN research_source_documents doc ON doc.source_id=s.id
 WHERE h.id=? AND s.verification='retrieved'`,id).Scan(&objective,&d.Name,&raw,&d.SourceURL,&d.SourceRevision,&d.SourceDigest)
 if err!=nil{return err}
 if err=json.Unmarshal([]byte(raw),&d.Definition);err!=nil{return err}
 if err=d.Definition.validate();err!=nil{return err}
 if d.Name!="Battery voltage"||d.Definition.Unit!="V"{return errors.New("unsupported validation type")}
 d.ID=fmt.Sprintf("research_%d",id);d.HypothesisID=id;d.Evidence=v
 payload,err:=json.Marshal(d);if err!=nil{return err}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 if _,err=tx.ExecContext(ctx,"INSERT INTO research_decoder_registry(id,hypothesis_id,objective_id,definition) VALUES(?,?,?,?) ON CONFLICT(hypothesis_id) DO NOTHING",d.ID,id,objective,string(payload));err!=nil{return err}
 if _,err=tx.ExecContext(ctx,"UPDATE research_objective_hypotheses SET state='validated' WHERE id=?",id);err!=nil{return err}
 if _,err=tx.ExecContext(ctx,"UPDATE research_objectives SET state='validated',updated_at=CURRENT_TIMESTAMP WHERE id=?",objective);err!=nil{return err}
 return tx.Commit()
}
func(r *researchService) registeredDecoders(ctx context.Context)([]validatedResearchDecoder,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT definition FROM research_decoder_registry ORDER BY id LIMIT 16")
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]validatedResearchDecoder{}
 for rows.Next(){var raw string;var d validatedResearchDecoder;if err=rows.Scan(&raw);err!=nil{return nil,err}
 if json.Unmarshal([]byte(raw),&d)==nil&&d.Definition.validate()==nil&&d.Evidence.Eligible{out=append(out,d)}
 }
 return out,rows.Err()
}
