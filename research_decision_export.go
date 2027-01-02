package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "io"
 "net/http"
 "net/url"
 "os"
 "strconv"
 "strings"
 "time"
)

const decisionExportMax int64=64*1024*1024
var decisionExportSlots=make(chan struct{},1)
type decisionExportRow struct {
 ID int64 `json:"id"`
 Provider string `json:"provider,omitempty"`
 Model string `json:"model,omitempty"`
 APIAttempts json.RawMessage `json:"api_attempts,omitempty"`
 ObjectiveID int64 `json:"objective_id"`
 Signal string `json:"signal"`
 CreatedAt string `json:"created_at_utc"`
 Kind string `json:"kind"`
 State string `json:"state"`
 Day string `json:"day_utc"`
 Reason string `json:"reason"`
 Request string `json:"request"`
 Result string `json:"result"`
}
type boundedDecisionWriter struct{w io.Writer;n int64}
func(w *boundedDecisionWriter) Write(p []byte)(int,error){
 if int64(len(p))>decisionExportMax-w.n{return 0,errors.New("Full decision history exceeds export safety limit")}
 n,err:=w.w.Write(p);w.n+=int64(n);return n,err
}
func writeDecisionHistory(ctx context.Context,db *sql.DB,dest io.Writer)(int,error){
 rows,err:=db.QueryContext(ctx,`SELECT s.id,s.objective_id,COALESCE(o.signal,''),s.created_at,s.kind,s.state,s.day,
 COALESCE(r.reason,''),s.request,s.result,COALESCE(p.provider,''),COALESCE(p.model,''),COALESCE((SELECT json_group_array(json(detail)) FROM research_api_diagnostics a WHERE a.step_id=s.id),'[]') FROM research_objective_steps s
 LEFT JOIN research_objectives o ON o.id=s.objective_id
 LEFT JOIN research_step_rationale r ON r.step_id=s.id LEFT JOIN research_step_provider p ON p.step_id=s.id ORDER BY s.id`)
 if err!=nil{return 0,err};defer rows.Close()
 enc:=json.NewEncoder(&boundedDecisionWriter{w:dest})
 count:=0
 for rows.Next(){
  var d decisionExportRow;var attempts string
  if err=rows.Scan(&d.ID,&d.ObjectiveID,&d.Signal,&d.CreatedAt,&d.Kind,&d.State,&d.Day,&d.Reason,&d.Request,&d.Result,&d.Provider,&d.Model,&attempts);err!=nil{return count,err}
  if attempts!="[]"{d.APIAttempts=json.RawMessage(attempts)}
  if err=enc.Encode(d);err!=nil{return count,err};count++
 }
 return count,rows.Err()
}
func(r *researchService) handleDecisionExport(w http.ResponseWriter,req *http.Request,path string){
 w.Header().Set("Cache-Control","no-store")
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Explicit export request required"});return}
 ctx,cancel:=context.WithTimeout(req.Context(),4*time.Second);defer cancel()
 // This is the research database only, not the vehicle capture database.
 uri:=url.URL{Scheme:"file",Path:path,RawQuery:"mode=ro&_query_only=1&_busy_timeout=500"}
 db,err:=sql.Open("sqlite3",uri.String());if err!=nil{writeJSON(w,503,map[string]string{"error":"History unavailable"});return};defer db.Close()
 db.SetMaxOpenConns(1)
 temp,err:=os.CreateTemp("","can-decisions-*.jsonl");if err!=nil{writeJSON(w,503,map[string]string{"error":"Could not prepare export"});return};defer os.Remove(temp.Name());defer temp.Close()
 n,err:=writeDecisionHistory(ctx,db,temp)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Full export could not be prepared; no partial report returned"});return}
 info,err:=temp.Stat();if err!=nil{writeJSON(w,503,map[string]string{"error":"Export unavailable"});return}
 if _,err=temp.Seek(0,io.SeekStart);err!=nil{writeJSON(w,503,map[string]string{"error":"Export unavailable"});return}
 w.Header().Set("Content-Type","application/x-ndjson")
 w.Header().Set("Content-Disposition","attachment; filename=can-ai-decisions-"+time.Now().UTC().Format("20060102-150405")+".jsonl")
 w.Header().Set("Content-Length",strconv.FormatInt(info.Size(),10))
 w.Header().Set("X-Decision-Count",strconv.Itoa(n))
 // The query is finished before any network transfer.
 _,_=io.Copy(w,temp)
}
func proxyDecisionExport(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 w.Header().Set("X-Content-Type-Options","nosniff")
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Explicit export request required"});return}
 // Same-origin browser action only, under the existing trusted-LAN boundary.
 origin,err:=url.Parse(req.Header.Get("Origin"))
 if err!=nil||origin==nil||origin.Host!=req.Host||(origin.Scheme!="http"&&origin.Scheme!="https")||origin.User!=nil||origin.Path!=""||origin.RawQuery!=""||origin.Fragment!=""||strings.EqualFold(req.Header.Get("Sec-Fetch-Site"),"cross-site"){
  writeJSON(w,403,map[string]string{"error":"Open the Pi GUI directly to export decisions"});return
 }
 select{case decisionExportSlots<-struct{}{}:defer func(){<-decisionExportSlots}();default:writeJSON(w,503,map[string]string{"error":"Another export is running"});return}
 upstream,err:=http.NewRequestWithContext(req.Context(),http.MethodPost,"http://localhost/internal/decision-export",nil)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Export unavailable"});return}
 upstream.Header.Set("X-Research-Control","1")
 res,err:=researchProxyClient.Do(upstream);if err!=nil{writeJSON(w,503,map[string]string{"error":"Research service unavailable"});return};defer res.Body.Close()
 if res.StatusCode!=200{w.Header().Set("Content-Type","application/json");w.WriteHeader(res.StatusCode);_,_=io.Copy(w,io.LimitReader(res.Body,4096));return}
 // Stage the complete upstream response before sending success. A timeout
 // cannot leave a silently truncated successful report.
 if res.ContentLength<0||res.ContentLength>decisionExportMax{writeJSON(w,503,map[string]string{"error":"Invalid export size"});return}
 temp,err:=os.CreateTemp("","can-decision-download-*.jsonl");if err!=nil{writeJSON(w,503,map[string]string{"error":"Could not prepare download"});return};defer os.Remove(temp.Name());defer temp.Close()
 n,err:=io.Copy(temp,io.LimitReader(res.Body,decisionExportMax+1))
 if err!=nil||n!=res.ContentLength{writeJSON(w,503,map[string]string{"error":"Export incomplete; try again"});return}
 if _,err=temp.Seek(0,io.SeekStart);err!=nil{writeJSON(w,503,map[string]string{"error":"Export unavailable"});return}
 w.Header().Set("Content-Type","application/x-ndjson")
 w.Header().Set("Content-Disposition",res.Header.Get("Content-Disposition"))
 w.Header().Set("Content-Length",strconv.FormatInt(n,10))
 w.Header().Set("X-Decision-Count",res.Header.Get("X-Decision-Count"))
 _=http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60*time.Second))
 _,_=io.Copy(w,temp)
}
