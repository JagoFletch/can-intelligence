package main

import (
 "context"
 "encoding/json"
 "io"
 "net/http"
 "strings"
 "time"
)

type transmissionApprovalRecord struct {
 Digest string `json:"digest"`
 Scope transmissionScope `json:"scope"`
 State string `json:"state"`
 Evidence string `json:"evidence_reference"`
 ApprovedAt string `json:"approved_at"`
 RevokedAt string `json:"revoked_at"`
}
type transmissionAuditRecord struct {
 ID int64 `json:"id"`
 Digest string `json:"digest"`
 Action string `json:"action"`
 Reason string `json:"reason"`
 At string `json:"at"`
}
func (a *App) handleTransmissionSafety(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 fail:=func(status int,message string){writeJSON(w,status,map[string]string{"error":message})}
 if !researchAdminLoopback(req){fail(403,"Use the local SSH tunnel to administer transmission safety");return}
 ctx,cancel:=context.WithTimeout(req.Context(),2*time.Second);defer cancel()
 if req.Method==http.MethodPost{
 if req.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(req.Header.Get("Content-Type"),"application/json"){fail(403,"Invalid safety control request");return}
 var in struct{Action string `json:"action"`;Digest string `json:"digest"`}
 d:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));d.DisallowUnknownFields()
 if d.Decode(&in)!=nil||d.Decode(new(any))!=io.EOF||in.Action!="revoke"{fail(400,"Only revocation is available; active research is disabled");return}
 if err:=revokeTransmissionApproval(ctx,a.db,in.Digest);err!=nil{fail(409,"Approval could not be revoked");return}
 writeJSON(w,200,map[string]bool{"revoked":true});return
 }
 if req.Method!=http.MethodGet{fail(405,"GET or POST required");return}
 approvals:=[]transmissionApprovalRecord{}
 rows,err:=a.db.QueryContext(ctx,"SELECT scope_digest,scope_json,state,evidence_reference,COALESCE(approved_at,''),COALESCE(revoked_at,'') FROM transmission_approvals ORDER BY created_at DESC,scope_digest LIMIT 100")
 if err!=nil{fail(503,"Safety register unavailable");return}
 for rows.Next(){
 var r transmissionApprovalRecord;var raw string
 if err=rows.Scan(&r.Digest,&raw,&r.State,&r.Evidence,&r.ApprovedAt,&r.RevokedAt);err!=nil{break}
 if len(raw)>8192||json.Unmarshal([]byte(raw),&r.Scope)!=nil{continue}
 digest,e:=r.Scope.digest();if e!=nil||digest!=r.Digest{continue}
 approvals=append(approvals,r)
 }
 if err==nil{err=rows.Err()};rows.Close()
 if err!=nil{fail(503,"Safety register unavailable");return}
 audit:=[]transmissionAuditRecord{}
 rows,err=a.db.QueryContext(ctx,"SELECT id,scope_digest,action,substr(reason,1,500),created_at FROM transmission_audit ORDER BY id DESC LIMIT 100")
 if err!=nil{fail(503,"Safety audit unavailable");return}
 for rows.Next(){var r transmissionAuditRecord;if err=rows.Scan(&r.ID,&r.Digest,&r.Action,&r.Reason,&r.At);err!=nil{break};audit=append(audit,r)}
 if err==nil{err=rows.Err()};rows.Close()
 if err!=nil{fail(503,"Safety audit unavailable");return}
 writeJSON(w,200,map[string]any{"active_research_allowed":false,"approvals":approvals,"audit":audit})
}
