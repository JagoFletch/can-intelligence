package main

import (
 "context"
 "database/sql"
 "errors"
 "fmt"
 "sort"
 "strings"
 "time"
)

var researchFreeFallbacks=[]string{
 "recursive/flint-v1.1:free",
 "z-ai/glm-5.3:free",
 "prime-intellect/intellect-4:free",
 "google/gemma-4-31b-it:free",
 "google/gemma-4-26b-a4b-it:free",
}

func initResearchProviders(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_provider_health(
 model TEXT PRIMARY KEY, cooldown_until INTEGER NOT NULL DEFAULT 0,
 outcome TEXT NOT NULL DEFAULT '', updated_at INTEGER NOT NULL DEFAULT 0,
 attempts INTEGER NOT NULL DEFAULT 0, successes INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS research_provider_circuit(provider TEXT PRIMARY KEY,until_unix INTEGER NOT NULL);`)
 return err
}

type researchProviderHealth struct{
 Model string `json:"model"`
 CooldownUntil int64 `json:"cooldown_until"`
 Outcome string `json:"outcome"`
 Attempts int64 `json:"attempts"`
 Successes int64 `json:"successes"`
}
func(r *researchService) providerHealth(ctx context.Context)([]researchProviderHealth,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT model,cooldown_until,outcome,attempts,successes FROM research_provider_health ORDER BY updated_at DESC LIMIT 12")
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]researchProviderHealth{}
 for rows.Next(){var p researchProviderHealth;if err=rows.Scan(&p.Model,&p.CooldownUntil,&p.Outcome,&p.Attempts,&p.Successes);err!=nil{return nil,err};out=append(out,p)}
 return out,rows.Err()
}
func researchProviderOrder(preferred string)[]string{
 if !strings.HasSuffix(preferred,":free")||len(preferred)>200{return nil}
 out:=[]string{preferred};for _,m:=range researchFreeFallbacks{if m!=preferred{out=append(out,m)}}
 return out
}
type researchProviderError struct{Status int; RetryAfter time.Duration; Category string}
func(e *researchProviderError)Error()string{return fmt.Sprintf("Provider HTTP %d",e.Status)}

// Return only fixed diagnostic categories; never store response bodies or keys.
func providerOutcome(err error)(string,time.Duration,bool){
 if err==nil{return "Successful JSON response",0,false}
 var e *researchProviderError
 if errors.As(err,&e){
 switch e.Status{
 case 401,402,403:return e.Error(),30*time.Minute,false
 case 429:
 delay:=e.RetryAfter;if delay<5*time.Minute{delay=5*time.Minute};if delay>24*time.Hour{delay=24*time.Hour}
 return e.Error(),delay,true
 case 404,400:return e.Error(),time.Hour,true
 default:if e.Status>=500{return e.Error(),5*time.Minute,true};return e.Error(),5*time.Minute,false
 }
 }
 switch err.Error(){
 case "Paid research reservation budget reached","Paid usage needs a GBP budget and per-request reservation":return err.Error(),0,false
 case "Provider connection failed","Provider response timed out","Invalid provider response size","Provider response read failed","Provider response exceeds envelope limit","Provider JSON content exceeds limit","Invalid provider response","Provider returned empty content","Provider returned truncated content","Provider returned invalid JSON","Provider returned invalid decision JSON":
 return err.Error(),5*time.Minute,true
 default:return "Provider request unsuccessful",5*time.Minute,false
 }
}

// The caller has already reserved its first attempt in the shared ledger.
// Reserve every additional actual request separately before transmission.
// Never fall back to paid models or repeat a model within this decision.
func(r *researchService) requestWithFallback(ctx context.Context,preferred,key,system,summary string)(string,error){
 return r.requestWithFallbackUsing(ctx,preferred,key,system,summary,requestResearchJSON)
}
type researchDecisionStepKey struct{}
type researchProviderCall func(context.Context,string,string,string,string)(string,error)
func(r *researchService) requestWithFallbackUsing(ctx context.Context,preferred,key,system,summary string,call researchProviderCall)(string,error){
 return r.requestProviderPool(ctx,researchProviderConfig{Provider:"openrouter",Model:preferred,Key:key,DailyLimit:10},system,summary,call)
}

func(r *researchService) requestConfiguredProvider(ctx context.Context,c researchProviderConfig,system,summary string)(string,error){
 return r.requestProviderPool(ctx,c,system,summary,func(ctx context.Context,model,key,system,summary string)(string,error){return r.accountedProviderCall(ctx,c,model,system,summary)})
}

func(r *researchService) providerReady(ctx context.Context,c researchProviderConfig)(string,error){
 var until int64
 err:=r.db.QueryRowContext(ctx,"SELECT until_unix FROM research_provider_circuit WHERE provider=?",c.Provider).Scan(&until)
 if err!=nil&&!errors.Is(err,sql.ErrNoRows){return "",err}
 if until>time.Now().Unix(){return "Provider rate-limit cooldown",nil}
 models,err:=r.rankedModels(ctx,c);if err!=nil{return "",err}
 if len(models)==0{return "All approved models are cooling down",nil};return "",nil
}
func(r *researchService) rankedModels(ctx context.Context,c researchProviderConfig)([]string,error){
 var models []string
 if c.Provider=="openrouter"&&strings.HasSuffix(c.Model,":free"){models=researchProviderOrder(c.Model)}else if c.Paid&&(c.Provider=="openrouter"||c.Provider=="openai"||c.Provider=="anthropic")&&validResearchModel(c.Model){models=[]string{c.Model}}else if !c.Paid&&freeDirectModel(c.Provider,c.Model){models=[]string{c.Model};for _,m:=range directResearchModels(c.Provider){if m!=c.Model{models=append(models,m)}}}
 type choice struct{model string;score float64}
 choices:=[]choice{}
 for _,model:=range models{
  key:=model;if c.Provider!="openrouter"{key=c.Provider+":"+model}
  var until,attempts,successes int64
  err:=r.db.QueryRowContext(ctx,"SELECT cooldown_until,attempts,successes FROM research_provider_health WHERE model=?",key).Scan(&until,&attempts,&successes)
  if err!=nil&&!errors.Is(err,sql.ErrNoRows){return nil,err}
  if until>time.Now().Unix(){continue}
  score:=float64(successes+1)/float64(attempts+2)
  if model==c.Model{score+=0.03}
  choices=append(choices,choice{model,score})
 }
 sort.SliceStable(choices,func(i,j int)bool{return choices[i].score>choices[j].score})
 out:=[]string{};for _,x:=range choices{out=append(out,x.model)};return out,nil
}
func(r *researchService) updateProviderCircuit(ctx context.Context,c researchProviderConfig,callErr error)error{
 if callErr==nil{_,err:=r.db.ExecContext(ctx,"DELETE FROM research_provider_circuit WHERE provider=?",c.Provider);return err}
 var e *researchProviderError
 if c.Provider!="openrouter"||!strings.HasSuffix(c.Model,":free")||!errors.As(callErr,&e)||e.Status!=429{return nil}
 var n int
 err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_provider_health WHERE model LIKE '%:free' AND outcome='Provider HTTP 429' AND updated_at>=? AND updated_at>=COALESCE((SELECT MAX(updated_at) FROM research_provider_health WHERE model LIKE '%:free' AND outcome='Successful JSON response'),0)",time.Now().Add(-5*time.Minute).Unix()).Scan(&n)
 if err!=nil||n<2{return err}
 _,err=r.db.ExecContext(ctx,"INSERT INTO research_provider_circuit VALUES(?,?) ON CONFLICT(provider) DO UPDATE SET until_unix=MAX(until_unix,excluded.until_unix)",c.Provider,time.Now().Add(15*time.Minute).Unix())
 return err
}
func(r *researchService) requestProviderPool(ctx context.Context,c researchProviderConfig,system,summary string,call researchProviderCall)(string,error){
 if reason,err:=r.providerReady(ctx,c);err!=nil{return "",err}else if reason!=""{return "",errors.New(reason)}
 models,err:=r.rankedModels(ctx,c);if err!=nil{return "",err}
 if len(models)==0||c.Key==""{return "",errors.New("No approved provider configured")}
 attempts:=0
 var last error
 for _,model:=range models{
 if ctx.Err()!=nil{return "",ctx.Err()}
 healthKey:=model;if c.Provider!="openrouter"{healthKey=c.Provider+":"+model}
 var until int64
 err:=r.db.QueryRowContext(ctx,"SELECT cooldown_until FROM research_provider_health WHERE model=?",healthKey).Scan(&until)
 if err!=nil&&!errors.Is(err,sql.ErrNoRows){return "",err}
 if until>time.Now().Unix(){continue}
 if attempts>=2{break}
 if deadline,ok:=ctx.Deadline();ok&&attempts>0&&time.Until(deadline)<8*time.Second{break}
 var retryID int64
 r.mu.Lock()
 if !r.enabled||ctx.Err()!=nil{r.mu.Unlock();return "",context.Canceled}
 if attempts>0{
 day:=time.Now().UTC().Format("2006-01-02")
 var count int
 err=r.db.QueryRowContext(ctx,`SELECT (SELECT COUNT(*) FROM research_plans WHERE day=?)+(SELECT COUNT(*) FROM research_feedback WHERE day=?)+(SELECT COUNT(*) FROM research_run_evidence WHERE day=?)+(SELECT COUNT(*) FROM research_objective_steps WHERE day=?)`,day,day,day,day).Scan(&count)
 if err!=nil||c.allowanceReached(count){r.mu.Unlock();break}
 res,e:=r.db.ExecContext(ctx,"INSERT INTO research_objective_steps(objective_id,kind,request,state,day) VALUES(0,'provider_retry','{}','running',?)",day)
 if e!=nil{r.mu.Unlock();return "",e};retryID,e=res.LastInsertId();if e!=nil{r.mu.Unlock();return "",e}
 }
 r.mu.Unlock()
 attempts++
 raw,callErr:=call(ctx,model,c.Key,system,summary)
 if callErr==nil{callErr=validateResearchDecisionResponse(system,raw)}
 if step,ok:=ctx.Value(researchDecisionStepKey{}).(int64);ok{save,stop:=context.WithTimeout(context.Background(),2*time.Second);_,_=r.db.ExecContext(save,"INSERT OR REPLACE INTO research_step_provider VALUES(?,?,?)",step,c.Provider,model);stop()}
 outcome,delay,retry:=providerOutcome(callErr)
 // Persist even on cancellation using a short independent context. Do not
 // store the prompt, API key, provider body or any private vehicle data.
 save,stop:=context.WithTimeout(context.Background(),2*time.Second)
 success:=0;if callErr==nil{success=1}
 _,saveErr:=r.db.ExecContext(save,`INSERT INTO research_provider_health(model,cooldown_until,outcome,updated_at,attempts,successes)
 VALUES(?,?,?,?,1,?) ON CONFLICT(model) DO UPDATE SET cooldown_until=excluded.cooldown_until,outcome=excluded.outcome,updated_at=excluded.updated_at,attempts=attempts+1,successes=successes+excluded.successes`,healthKey,time.Now().Add(delay).Unix(),outcome,time.Now().Unix(),success)
 if retryID!=0{state:="failed";if callErr==nil{state="completed"};if ctx.Err()!=nil{state="interrupted"};_,e:=r.db.ExecContext(save,"UPDATE research_objective_steps SET state=?,result=? WHERE id=?",state,healthKey+": "+outcome,retryID);if saveErr==nil{saveErr=e}}
 if saveErr==nil{saveErr=r.updateProviderCircuit(save,c,callErr)}
 stop()
 if saveErr!=nil{return "",saveErr}
 if callErr==nil{return raw,nil}
 last=callErr
 if !retry{return "",callErr}
 if reason,e:=r.providerReady(ctx,c);e!=nil{return "",e}else if reason!=""{return "",callErr}
 }
 if last!=nil{return "",last}
 return "",errors.New("All approved models are cooling down")
}
