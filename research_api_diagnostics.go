package main
import("context";"encoding/json";"errors";"io";"strings";"time")
func researchHTTPErrorCategory(body io.Reader)string{
 raw,e:=io.ReadAll(io.LimitReader(body,16385));if e!=nil||len(raw)>16384{return "unclassified"}
 var v struct{Error struct{Code any `json:"code"`;Type string `json:"type"`;Status string `json:"status"`;Message string `json:"message"`} `json:"error"`}
 if json.Unmarshal(raw,&v)!=nil{return "unclassified"}
 // Interpret provider text locally, never persist it or emit it to the GUI.
 m:=strings.ToLower(v.Error.Message+" "+v.Error.Type+" "+v.Error.Status)
 switch{
 case strings.Contains(m,"json_schema")||strings.Contains(m,"json schema")||strings.Contains(m,"response_format"):return "structured_output"
 case strings.Contains(m,"reasoning_effort")||strings.Contains(m,"reasoning effort"):return "reasoning_parameter"
 case strings.Contains(m,"tokens per day")||strings.Contains(m,"requests per day")||strings.Contains(m,"daily quota"):return "daily_quota"
 case strings.Contains(m,"tokens per minute")||strings.Contains(m,"requests per minute"):return "minute_quota"
 case strings.Contains(m,"quota")||strings.Contains(m,"rate limit")||strings.Contains(m,"resource_exhausted"):return "quota"
 case strings.Contains(m,"not found")||strings.Contains(m,"model_decommissioned")||strings.Contains(m,"model_not_found"):return "model_unavailable"
 case strings.Contains(m,"api key")||strings.Contains(m,"api_key")||strings.Contains(m,"unauthenticated"):return "credential"
 case strings.Contains(m,"context length")||strings.Contains(m,"context_length"):return "context_limit"
 case strings.Contains(m,"billing")||strings.Contains(m,"payment"):return "billing"
 }
 return "unclassified"
}
type researchAPIDiagnostic struct{
 UsageID int64 `json:"usage_id"`
 Provider string `json:"provider"`
 Model string `json:"model"`
 At string `json:"created_at_utc"`
 HTTPStatus int `json:"http_status,omitempty"`
 Category string `json:"category"`
 ElapsedMS int64 `json:"elapsed_ms"`
 RetryAfterSeconds int64 `json:"retry_after_seconds,omitempty"`
 InputTokens int64 `json:"input_tokens"`
 OutputTokens int64 `json:"output_tokens"`
 TokensKnown bool `json:"tokens_known"`
}
func(r *researchService) saveAPIDiagnostic(id int64,c researchProviderConfig,model string,started time.Time,u researchUsage,err error,step int64)error{
 d:=researchAPIDiagnostic{UsageID:id,Provider:c.Provider,Model:model,At:started.UTC().Format(time.RFC3339Nano),ElapsedMS:time.Since(started).Milliseconds(),Category:"ok",InputTokens:u.InputTokens,OutputTokens:u.OutputTokens,TokensKnown:u.TokensKnown}
 if err==nil{d.HTTPStatus=200}else{d.Category,_,_=providerOutcome(err);var he *researchProviderError;if errors.As(err,&he){d.HTTPStatus=he.Status;d.Category=he.Category;if d.Category==""{d.Category="unclassified"};if he.RetryAfter>0{d.RetryAfterSeconds=int64(he.RetryAfter/time.Second)}}}
 raw,e:=json.Marshal(d);if e!=nil{return e}
 ctx,cancel:=context.WithTimeout(context.Background(),2*time.Second);defer cancel()
 _,e=r.db.ExecContext(ctx,"INSERT INTO research_api_diagnostics(usage_id,step_id,detail) VALUES(?,?,?)",id,step,string(raw));return e
}
