package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "math"
 "strings"
 "time"
)

// Monetary amounts in integer millionths of GBP. User-configured per-call
// allowance is a reservation, NOT a quote or guaranteed provider charge.
type researchUsage struct{
 InputTokens int64 `json:"input_tokens"`
 OutputTokens int64 `json:"output_tokens"`
 ReasoningTokens int64 `json:"reasoning_tokens"`
 ReportedUSD *float64 `json:"reported_usd,omitempty"`
 TokensKnown bool `json:"tokens_known"`
}
type researchUsageSummary struct{
 Calls int64 `json:"calls"`
 PaidCalls int64 `json:"paid_calls"`
 InputTokens int64 `json:"input_tokens"`
 OutputTokens int64 `json:"output_tokens"`
 ReasoningTokens int64 `json:"reasoning_tokens"`
 UnknownTokens int64 `json:"unknown_tokens"`
 ReportedUSD float64 `json:"reported_usd"`
 UnreportedPaid int64 `json:"unreported_paid"`
 ReservedGBP int64 `json:"reserved_gbp_micros"`
}
type researchUsageStatus struct{
 Today researchUsageSummary `json:"today"`
 Month researchUsageSummary `json:"month"`
}
func initResearchUsage(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_api_usage(
 id INTEGER PRIMARY KEY, provider TEXT NOT NULL, model TEXT NOT NULL,
 day TEXT NOT NULL, paid INTEGER NOT NULL, reserved_gbp INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'reserved', input_tokens INTEGER NOT NULL DEFAULT 0,
 output_tokens INTEGER NOT NULL DEFAULT 0, reasoning_tokens INTEGER NOT NULL DEFAULT 0,
 tokens_known INTEGER NOT NULL DEFAULT 0, reported_usd REAL);
 CREATE TABLE IF NOT EXISTS research_api_diagnostics(usage_id INTEGER PRIMARY KEY,step_id INTEGER NOT NULL DEFAULT 0,detail TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS research_api_diagnostics_step ON research_api_diagnostics(step_id);
 CREATE INDEX IF NOT EXISTS research_api_usage_day ON research_api_usage(day);
 UPDATE research_api_usage SET state='interrupted' WHERE state='reserved';`)
 return err
}
func researchPaidCall(provider,model string)bool{
 if freeDirectModel(provider,model){return false};return provider!="openrouter"||!strings.HasSuffix(model,":free")
}
func(r *researchService) reserveProviderUsage(ctx context.Context,c researchProviderConfig,model string)(int64,error){
 paid:=researchPaidCall(c.Provider,model)
 var reserve int64
 if paid{
 if !c.Paid||c.ReservePence<1||c.DailyBudgetPence<1||c.MonthlyBudgetPence<1{return 0,errors.New("Paid usage needs a GBP budget and per-request reservation")}
 reserve=c.ReservePence*10000
 }
 now:=time.Now().UTC();day:=now.Format("2006-01-02");month:=now.Format("2006-01")+"-01"
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return 0,err};defer tx.Rollback()
 var count int;if err=tx.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_api_usage WHERE provider=? AND day=?",c.Provider,day).Scan(&count);err!=nil{return 0,err};if c.allowanceReached(count){return 0,errors.New("Provider daily request limit reached")}
 if paid{
 var daily,monthly int64
 if err=tx.QueryRowContext(ctx,"SELECT COALESCE(SUM(CASE WHEN day=? THEN reserved_gbp ELSE 0 END),0),COALESCE(SUM(reserved_gbp),0) FROM research_api_usage WHERE day>=? AND paid=1",day,month).Scan(&daily,&monthly);err!=nil{return 0,err}
 if daily+reserve>c.DailyBudgetPence*10000||monthly+reserve>c.MonthlyBudgetPence*10000{return 0,errors.New("Paid research reservation budget reached")}
 }
 res,err:=tx.ExecContext(ctx,"INSERT INTO research_api_usage(provider,model,day,paid,reserved_gbp) VALUES(?,?,?,?,?)",c.Provider,model,day,paid,reserve)
 if err!=nil{return 0,err};id,err:=res.LastInsertId();if err!=nil{return 0,err}
 return id,tx.Commit()
}
func(r *researchService) finishProviderUsage(id int64,u researchUsage,callErr error)error{
 ctx,cancel:=context.WithTimeout(context.Background(),2*time.Second);defer cancel()
 state:="completed";if callErr!=nil{state="failed"}
 _,err:=r.db.ExecContext(ctx,"UPDATE research_api_usage SET state=?,input_tokens=?,output_tokens=?,reasoning_tokens=?,tokens_known=?,reported_usd=? WHERE id=?",state,u.InputTokens,u.OutputTokens,u.ReasoningTokens,u.TokensKnown,u.ReportedUSD,id)
 return err
}
// Callers reserve the ordinary request allowance separately. This wrapper
// adds the monetary ledger before any actual network transmission.
func(r *researchService) accountedProviderCall(ctx context.Context,c researchProviderConfig,model,system,summary string)(string,error){
 id,err:=r.reserveProviderUsage(ctx,c,model);if err!=nil{return "",err}
 var usage researchUsage
 started:=time.Now()
 raw,callErr:=requestResearchProviderJSONWithUsage(ctx,c.Provider,model,c.Key,system,summary,&usage)
 if callErr==nil{callErr=validateResearchDecisionResponse(system,raw)}
 step,_:=ctx.Value(researchDecisionStepKey{}).(int64)
 if err=r.saveAPIDiagnostic(id,c,model,started,usage,callErr,step);err!=nil{return "",errors.New("Could not record API diagnostics")}
 if err=r.finishProviderUsage(id,usage,callErr);err!=nil{return "",errors.New("Could not record provider usage")}
 return raw,callErr
}
func parseResearchUsage(provider string,b []byte)researchUsage{
 if provider=="google"{
 var response struct{Usage *struct{Prompt *int64 `json:"promptTokenCount"`;Candidates *int64 `json:"candidatesTokenCount"`;Thoughts int64 `json:"thoughtsTokenCount"`} `json:"usageMetadata"`}
 var u researchUsage
 if json.Unmarshal(b,&response)!=nil||response.Usage==nil{return u}
 v:=response.Usage
 if v.Prompt!=nil&&v.Candidates!=nil&&*v.Prompt>=0&&*v.Prompt<=10000000&&*v.Candidates>=0&&*v.Candidates<=10000000&&v.Thoughts>=0&&v.Thoughts<=10000000{u.InputTokens=*v.Prompt;u.OutputTokens=*v.Candidates+v.Thoughts;u.ReasoningTokens=v.Thoughts;u.TokensKnown=true}
 return u
 }
 var response struct{Usage *struct{
 Prompt *int64 `json:"prompt_tokens"`
 Completion *int64 `json:"completion_tokens"`
 Input *int64 `json:"input_tokens"`
 Output *int64 `json:"output_tokens"`
 CacheRead int64 `json:"cache_read_input_tokens"`
 CacheCreate int64 `json:"cache_creation_input_tokens"`
 Cost *float64 `json:"cost"`
 Details struct{Reasoning int64 `json:"reasoning_tokens"`} `json:"completion_tokens_details"`
 } `json:"usage"`}
 var u researchUsage
 if json.Unmarshal(b,&response)!=nil||response.Usage==nil{return u}
 v:=response.Usage
 in,out:=v.Prompt,v.Completion
 if provider=="anthropic"{in,out=v.Input,v.Output}
 if in!=nil&&out!=nil&&*in>=0&&*out>=0&&*in<=10000000&&*out<=10000000{
 u.InputTokens=*in;u.OutputTokens=*out;u.TokensKnown=true
 if provider=="anthropic"&&v.CacheRead>=0&&v.CacheRead<=10000000&&v.CacheCreate>=0&&v.CacheCreate<=10000000{u.InputTokens+=v.CacheRead+v.CacheCreate}
 if v.Details.Reasoning>=0&&v.Details.Reasoning<=u.OutputTokens{u.ReasoningTokens=v.Details.Reasoning}
 }
 if provider=="openrouter"&&v.Cost!=nil&&*v.Cost>=0&&*v.Cost<=100000&&!math.IsNaN(*v.Cost)&&!math.IsInf(*v.Cost,0){u.ReportedUSD=v.Cost}
 return u
}
func(r *researchService) usageStatus(ctx context.Context)(researchUsageStatus,error){
 var s researchUsageStatus
 now:=time.Now().UTC()
 for _,period:=range []struct{start string;target *researchUsageSummary}{{now.Format("2006-01-02"),&s.Today},{now.Format("2006-01")+"-01",&s.Month}}{
 p:=period.target
 err:=r.db.QueryRowContext(ctx,`SELECT COUNT(*),COALESCE(SUM(paid),0),COALESCE(SUM(input_tokens),0),COALESCE(SUM(output_tokens),0),COALESCE(SUM(reasoning_tokens),0),COALESCE(SUM(CASE WHEN tokens_known=0 THEN 1 ELSE 0 END),0),COALESCE(SUM(reported_usd),0),COALESCE(SUM(CASE WHEN paid=1 AND reported_usd IS NULL THEN 1 ELSE 0 END),0),COALESCE(SUM(reserved_gbp),0) FROM research_api_usage WHERE day>=?`,period.start).Scan(&p.Calls,&p.PaidCalls,&p.InputTokens,&p.OutputTokens,&p.ReasoningTokens,&p.UnknownTokens,&p.ReportedUSD,&p.UnreportedPaid,&p.ReservedGBP)
 if err!=nil{return s,err}
 }
 return s,nil
}
