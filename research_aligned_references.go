package main

import (
 "context"
 "crypto/sha256"
 "database/sql"
 "encoding/csv"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "math"
 "strconv"
 "strings"
 "time"
)

const alignedReferenceMaxRows=512
type alignedDiagnosticSample struct{
 Signal string `json:"signal"`
 DID string `json:"did"`
 RequestID string `json:"request_id"`
 Unit string `json:"unit"`
 Timestamp string `json:"timestamp"`
 Value float64 `json:"value"`
}
type alignedDiagnosticSeries struct{
 ID string `json:"id"`
 Signal string `json:"signal"`
 DID string `json:"did"`
 RequestID string `json:"request_id"`
 Unit string `json:"unit"`
 Samples int `json:"samples"`
 First string `json:"first"`
 Last string `json:"last"`
}
func initAlignedReferences(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_aligned_series(
 id TEXT PRIMARY KEY,signal TEXT NOT NULL,did TEXT NOT NULL,request_id TEXT NOT NULL,unit TEXT NOT NULL,
 source TEXT NOT NULL, imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS research_aligned_samples(
 series_id TEXT NOT NULL, timestamp TEXT NOT NULL,value REAL NOT NULL,
 PRIMARY KEY(series_id,timestamp));`)
 return err
}
// Explicit normalised CSV with a UTC offset in every timestamp. This does
// not claim to interpret arbitrary FORScan CSV/FSL exports or infer clocks.
func parseAlignedReferenceCSV(input string)([]alignedDiagnosticSample,error){
 if len(input)>128*1024{return nil,errors.New("Reference CSV exceeds 128 KiB")}
 reader:=csv.NewReader(strings.NewReader(input))
 header,err:=reader.Read();if err!=nil||strings.Join(header,",")!="timestamp,request_id,did,value,unit"{return nil,errors.New("Expected timestamp,request_id,did,value,unit")}
 out:=[]alignedDiagnosticSample{}
 seen:=map[string]bool{}
 for{
  row,e:=reader.Read();if e==io.EOF{break};if e!=nil{return nil,e}
  if len(out)>=alignedReferenceMaxRows{return nil,errors.New("Maximum 512 samples per series")}
  ts,e:=time.Parse(time.RFC3339Nano,row[0]);if e!=nil{return nil,errors.New("Timestamp must be ISO 8601 with explicit UTC offset")}
  if ts.Year()<2000||ts.After(time.Now().Add(5*time.Minute)){return nil,errors.New("Invalid observation timestamp")}
  request,did:=strings.ToUpper(row[1]),strings.ToUpper(row[2])
  def,ok:=diagnosticPIDs[did]
  if did=="EF5E"&&request=="726"{def=diagnosticPID{Signal:"Battery state of charge",Unit:"%"};ok=true}else if request!="7E0"{return nil,errors.New("Unsupported reference module")}
  if !ok||row[4]!=def.Unit{return nil,errors.New("Unsupported DID or unit")}
  value,e:=strconv.ParseFloat(row[3],64);if e!=nil||math.IsNaN(value)||math.IsInf(value,0)||math.Abs(value)>1e8{return nil,errors.New("Invalid reference value")}
  if def.Unit=="%"&&(value<0||value>100){return nil,errors.New("Percentage outside range")}
  s:=alignedDiagnosticSample{Signal:def.Signal,DID:did,RequestID:request,Unit:def.Unit,Timestamp:ts.UTC().Format(time.RFC3339Nano),Value:value}
  if len(out)>0&&(s.DID!=out[0].DID||s.RequestID!=out[0].RequestID){return nil,errors.New("Import one module and DID per series")}
  if seen[s.Timestamp]{return nil,errors.New("Duplicate timestamp")};seen[s.Timestamp]=true;out=append(out,s)
 }
 if len(out)<2{return nil,errors.New("At least two samples required")}
 return out,nil
}
func(r *researchService) importAlignedReferences(ctx context.Context,input string)(string,error){
 samples,err:=parseAlignedReferenceCSV(input);if err!=nil{return "",err}
 r.mu.Lock();defer r.mu.Unlock()
 if r.enabled||r.cancel!=nil{return "",errors.New("Disable automatic discovery before importing references")}
 digest:=fmt.Sprintf("%x",sha256.Sum256([]byte(input)))
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return "",err};defer tx.Rollback()
 first:=samples[0]
 if _,err=tx.ExecContext(ctx,"INSERT OR IGNORE INTO research_aligned_series(id,signal,did,request_id,unit,source) VALUES(?,?,?,?,?,?)",digest,first.Signal,first.DID,first.RequestID,first.Unit,"User-supplied timestamped diagnostic CSV; clock alignment and measurement identity require confirmation");err!=nil{return "",err}
 var count int;if err=tx.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_aligned_series").Scan(&count);err!=nil{return "",err};if count>64{return "",errors.New("Maximum 64 reference series")}
 for _,s:=range samples{if _,err=tx.ExecContext(ctx,"INSERT OR IGNORE INTO research_aligned_samples VALUES(?,?,?)",digest,s.Timestamp,s.Value);err!=nil{return "",err}}
 return digest,tx.Commit()
}
func(r *researchService) alignedSeries(ctx context.Context,signal string)([]alignedDiagnosticSeries,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT s.id,s.signal,s.did,s.request_id,s.unit,COUNT(p.timestamp),MIN(p.timestamp),MAX(p.timestamp)
 FROM research_aligned_series s JOIN research_aligned_samples p ON p.series_id=s.id
 WHERE (?='' OR s.signal=?) GROUP BY s.id ORDER BY s.imported_at DESC,s.id LIMIT 64`,signal,signal)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]alignedDiagnosticSeries{}
 for rows.Next(){var v alignedDiagnosticSeries;if err=rows.Scan(&v.ID,&v.Signal,&v.DID,&v.RequestID,&v.Unit,&v.Samples,&v.First,&v.Last);err!=nil{return nil,err};out=append(out,v)}
 return out,rows.Err()
}
type alignedCorrelationResult struct{
 SeriesID string `json:"series_id"`
 Pairs int `json:"pairs"`
 CandidateChanges int `json:"candidate_changes"`
 ReferenceChanges int `json:"reference_changes"`
 Pearson *float64 `json:"pearson,omitempty"`
 Truncated bool `json:"truncated"`
 Note string `json:"note"`
}
func(r *researchService) correlateDiagnostic(ctx context.Context,objective,hypothesis int64,series string,q investigationQuery)(alignedCorrelationResult,error){
 out:=alignedCorrelationResult{SeriesID:series,Note:"Unique nearest pairs within 100 ms, no extrapolation. User-supplied clock alignment not independently verified. Correlation alone is not validation."}
 var raw,signal,unit string
 if err:=r.db.QueryRowContext(ctx,`SELECT h.definition,o.signal,s.unit FROM research_objective_hypotheses h JOIN research_objectives o ON o.id=h.objective_id
 JOIN research_objective_sources src ON src.id=h.source_id AND src.objective_id=o.id
 JOIN research_aligned_series s ON s.signal=o.signal WHERE h.id=? AND o.id=? AND s.id=? AND src.verification='retrieved'`,hypothesis,objective,series).Scan(&raw,&signal,&unit);err!=nil{return out,err}
 var h passiveHypothesis;if err:=json.Unmarshal([]byte(raw),&h);err!=nil{return out,err};if err:=h.validate();err!=nil{return out,err}
 if h.Unit!=unit||q.Interface!=h.Interface||q.CANID!=h.CANID||q.Extended!=h.Extended{return out,errors.New("Candidate must match reference unit and query")}
 rows,err:=r.db.QueryContext(ctx,"SELECT timestamp,value FROM research_aligned_samples WHERE series_id=? LIMIT 512",series);if err!=nil{return out,err}
 reference:=[]researchPoint{}
 for rows.Next(){var stamp string;var v float64;if err=rows.Scan(&stamp,&v);err!=nil{rows.Close();return out,err};t,e:=time.Parse(time.RFC3339Nano,stamp);if e==nil{reference=append(reference,researchPoint{t,v})}}
 err=rows.Err();rows.Close();if err!=nil{return out,err}
 data,err:=r.targetedEvidence(ctx,q);if err!=nil{return out,err}
 var samples struct{Frames []researchFrame `json:"frames"`;Truncated bool `json:"truncated"`}
 if err=json.Unmarshal(data,&samples);err!=nil{return out,err}
 candidate:=[]researchPoint{}
 for _,f:=range samples.Frames{t,e:=time.Parse(time.RFC3339Nano,f.Timestamp);if e!=nil{continue};b,e:=hex.DecodeString(f.Data);if e!=nil{continue};v,ok:=h.decode(b);if ok{candidate=append(candidate,researchPoint{t,v})}}
 out.Truncated=samples.Truncated
 out.Pairs,out.CandidateChanges,out.ReferenceChanges,out.Pearson=researchAlign(candidate,reference)
 return out,nil
}
