package main

import (
 "context"
 "crypto/sha256"
 "database/sql"
 "encoding/hex"
 "encoding/json"
 "errors"
 "io"
 "net/http"
 "strings"
 "time"
)

const researchExchangeVehicle="UK Ford Transit V363 2014 2.2 TDCi Euro 5"
const researchExchangeMax=256*1024

type exchangeHypothesis struct{
 Signal string `json:"signal"`
 Definition passiveHypothesis `json:"definition"`
 State string `json:"state"`
 SourceURL string `json:"source_url,omitempty"`
 Revision string `json:"revision,omitempty"`
 Digest string `json:"sha256,omitempty"`
}
type exchangeLead struct{
 Signal string `json:"signal"`
 Note string `json:"note"`
 SourceURL string `json:"source_url,omitempty"`
}
type researchExchange struct{
 Version int `json:"version"`
 Vehicle string `json:"vehicle"`
 ExportedAt string `json:"exported_at,omitempty"`
 Objectives []investigationObjective `json:"objectives,omitempty"`
 Hypotheses []exchangeHypothesis `json:"hypotheses,omitempty"`
 Leads []exchangeLead `json:"leads,omitempty"`
}
func initResearchExchange(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_imported_leads(
 digest TEXT PRIMARY KEY,signal TEXT NOT NULL,note TEXT NOT NULL,source_url TEXT NOT NULL,
 approved INTEGER NOT NULL DEFAULT 0, imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE INDEX IF NOT EXISTS research_imported_leads_signal ON research_imported_leads(signal,approved);`)
 return err
}
func(r *researchService) exportResearchKnowledge(ctx context.Context)(researchExchange,error){
 out:=researchExchange{Version:1,Vehicle:researchExchangeVehicle,ExportedAt:time.Now().UTC().Format(time.RFC3339)}
 objectives,err:=r.objectives(ctx);if err!=nil{return out,err}
 // Omit free-text goals and advice, which may contain private or generated material.
 for _,o:=range objectives{out.Objectives=append(out.Objectives,investigationObjective{ID:o.ID,Signal:o.Signal,State:o.State,Priority:o.Priority,Advice:opportunityAdvice{Requires:o.Advice.Requires}})}
 rows,err:=r.db.QueryContext(ctx,`SELECT o.signal,h.definition,h.state,COALESCE(s.url,''),COALESCE(s.revision,''),COALESCE(d.sha256,'')
 FROM research_objective_hypotheses h JOIN research_objectives o ON o.id=h.objective_id
 LEFT JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=o.id
 LEFT JOIN research_source_documents d ON d.source_id=s.id
 ORDER BY CASE WHEN h.state='validated' THEN 0 ELSE 1 END,h.id DESC LIMIT 200`)
 if err!=nil{return out,err};defer rows.Close()
 for rows.Next(){
 var h exchangeHypothesis;var raw string
 if err=rows.Scan(&h.Signal,&raw,&h.State,&h.SourceURL,&h.Revision,&h.Digest);err!=nil{return out,err}
 if json.Unmarshal([]byte(raw),&h.Definition)!=nil||h.Definition.validate()!=nil{continue}
 // Only pinned public GitHub documents are exported; never arbitrary URLs.
 if !strings.HasPrefix(h.SourceURL,"https://raw.githubusercontent.com/"){h.SourceURL="";h.Revision="";h.Digest=""}
 out.Hypotheses=append(out.Hypotheses,h)
 }
 return out,rows.Err()
}
// Import deliberately accepts leads only, not registry state, scripts or
// previously validated definitions. All leads require separate local approval.
func(r *researchService) importResearchLeads(ctx context.Context,in researchExchange)(int64,error){
 if in.Version!=1||in.Vehicle!=researchExchangeVehicle||len(in.Objectives)!=0||len(in.Hypotheses)!=0||len(in.Leads)<1||len(in.Leads)>40{return 0,errors.New("Expected version 1 vehicle-matched lead package (1–40 leads only)")}
 r.mu.Lock();defer r.mu.Unlock()
 if r.enabled||r.cancel!=nil{return 0,errors.New("Disable automatic discovery before importing")}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return 0,err};defer tx.Rollback()
 var added int64
 for _,l:=range in.Leads{
 l.Signal=strings.TrimSpace(l.Signal);l.Note=strings.TrimSpace(l.Note)
 if len(l.Signal)<3||len(l.Signal)>64||len(l.Note)<1||len(l.Note)>2000||len(l.SourceURL)>512{return 0,errors.New("Invalid lead length")}
 if l.SourceURL!=""&&(!strings.HasPrefix(l.SourceURL,"https://github.com/")&&!strings.HasPrefix(l.SourceURL,"https://raw.githubusercontent.com/")){return 0,errors.New("Only public GitHub source references are accepted")}
 if strings.ContainsAny(l.SourceURL,"?#@"){return 0,errors.New("Source URL must not contain credentials or query parameters")}
 var n int
 if err=tx.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_objectives WHERE signal=?",l.Signal).Scan(&n);err!=nil{return 0,err};if n!=1{return 0,errors.New("Lead must refer to an existing investigation")}
 data,_:=json.Marshal(l);digest:=sha256.Sum256(data)
 res,e:=tx.ExecContext(ctx,"INSERT OR IGNORE INTO research_imported_leads(digest,signal,note,source_url) VALUES(?,?,?,?)",hex.EncodeToString(digest[:]),l.Signal,l.Note,l.SourceURL);if e!=nil{return 0,e}
 count,e:=res.RowsAffected();if e!=nil{return 0,e};added+=count
 }
 var total int
 if err=tx.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_imported_leads").Scan(&total);err!=nil{return 0,err};if total>200{return 0,errors.New("Imported lead storage limit reached")}
 return added,tx.Commit()
}
type importedResearchLead struct{
 Digest string `json:"digest"`
 Signal string `json:"signal"`
 Note string `json:"note"`
 SourceURL string `json:"source_url"`
 Approved bool `json:"approved"`
}
func(r *researchService) importedLeads(ctx context.Context,signal string,approvedOnly bool)([]importedResearchLead,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT digest,signal,note,source_url,approved FROM research_imported_leads
 WHERE (?='' OR signal=?) AND (?=0 OR approved=1) ORDER BY imported_at DESC,digest LIMIT 40`,signal,signal,approvedOnly)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]importedResearchLead{}
 for rows.Next(){var l importedResearchLead;if err=rows.Scan(&l.Digest,&l.Signal,&l.Note,&l.SourceURL,&l.Approved);err!=nil{return nil,err};out=append(out,l)}
 return out,rows.Err()
}
func(r *researchService) handleResearchExchange(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 ctx,cancel:=context.WithTimeout(req.Context(),3*time.Second);defer cancel()
 if req.Method==http.MethodGet{
 if req.URL.Query().Get("leads")=="1"{leads,err:=r.importedLeads(ctx,"",false);if err!=nil{writeJSON(w,503,map[string]string{"error":"Leads unavailable"});return};writeJSON(w,200,leads);return}
 out,err:=r.exportResearchKnowledge(ctx);if err!=nil{writeJSON(w,503,map[string]string{"error":"Export unavailable"});return}
 b,err:=json.MarshalIndent(out,"","  ");if err!=nil||len(b)>researchExchangeMax{writeJSON(w,503,map[string]string{"error":"Export exceeds size limit"});return}
 w.Header().Set("Content-Type","application/json");w.Header().Set("Content-Disposition","attachment; filename=can-investigation-knowledge.json");_,_=w.Write(b);return
 }
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(req.Header.Get("Content-Type"),"application/json"){writeJSON(w,403,map[string]string{"error":"Invalid exchange request"});return}
 if req.URL.Query().Get("references")=="1"{
 var in struct{CSV string `json:"csv"`};d:=json.NewDecoder(http.MaxBytesReader(w,req.Body,researchExchangeMax));d.DisallowUnknownFields()
 if d.Decode(&in)!=nil||d.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Invalid reference import"});return}
 id,err:=r.importAlignedReferences(ctx,in.CSV);if err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return};writeJSON(w,200,map[string]string{"series_id":id});return
 }
 if req.URL.Query().Get("leads")=="1"{
 var in struct{Digest string `json:"digest"`;Action string `json:"action"`}
 d:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));d.DisallowUnknownFields()
 if d.Decode(&in)!=nil||d.Decode(new(any))!=io.EOF||len(in.Digest)!=64||(in.Action!="approve"&&in.Action!="revoke"&&in.Action!="delete"){writeJSON(w,400,map[string]string{"error":"Invalid lead action"});return}
 r.mu.Lock();defer r.mu.Unlock()
 if r.enabled||r.cancel!=nil{writeJSON(w,409,map[string]string{"error":"Disable research before reviewing imported leads"});return}
 var err error
 if in.Action=="delete"{_,err=r.db.ExecContext(ctx,"DELETE FROM research_imported_leads WHERE digest=?",in.Digest)}else{_,err=r.db.ExecContext(ctx,"UPDATE research_imported_leads SET approved=? WHERE digest=?",in.Action=="approve",in.Digest)}
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Lead update unsuccessful"});return};writeJSON(w,200,map[string]bool{"ok":true});return
 }
 var in researchExchange
 d:=json.NewDecoder(http.MaxBytesReader(w,req.Body,researchExchangeMax));d.DisallowUnknownFields()
 if d.Decode(&in)!=nil||d.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Invalid lead package"});return}
 n,err:=r.importResearchLeads(ctx,in);if err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return}
 writeJSON(w,200,map[string]int64{"imported":n})
}
func proxyResearchExchange(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if !researchAdminLoopback(req){writeJSON(w,403,map[string]string{"error":"Use the local SSH tunnel to exchange investigation knowledge"});return}
 if req.Method!=http.MethodGet&&req.Method!=http.MethodPost{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 if req.Method==http.MethodPost&&req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid request"});return}
 select{case researchProxySlots<-struct{}{}:defer func(){<-researchProxySlots}();default:writeJSON(w,503,map[string]string{"error":"Research busy"});return}
 target:="http://localhost/internal/exchange";if req.URL.Query().Get("references")=="1"{target+="?references=1"}else if req.URL.Query().Get("leads")=="1"{target+="?leads=1"}
 upstream,err:=http.NewRequestWithContext(req.Context(),req.Method,target,http.MaxBytesReader(w,req.Body,researchExchangeMax))
 if err!=nil{writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 upstream.Header.Set("Content-Type",req.Header.Get("Content-Type"));upstream.Header.Set("X-Research-Control",req.Header.Get("X-Research-Control"))
 res,err:=researchProxyClient.Do(upstream);if err!=nil{writeJSON(w,503,map[string]string{"error":"Research unavailable"});return};defer res.Body.Close()
 b,err:=io.ReadAll(io.LimitReader(res.Body,researchExchangeMax+1));if err!=nil||len(b)>researchExchangeMax{writeJSON(w,503,map[string]string{"error":"Exchange exceeds limit"});return}
 w.Header().Set("Content-Type","application/json");if v:=res.Header.Get("Content-Disposition");v!=""{w.Header().Set("Content-Disposition",v)};w.WriteHeader(res.StatusCode);_,_=w.Write(b)
}
