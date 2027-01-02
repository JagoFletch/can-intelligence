package main
import("context";"database/sql";"encoding/json";"errors";"os";"path/filepath";"sort";"strings";"time")
type researchPoolCard struct{
 Provider string `json:"provider"`
 Model string `json:"model"`
 State string `json:"state"`
 DailyLimit int `json:"daily_limit"`
 Calls int `json:"calls"`
 Paid bool `json:"paid"`
 Answered int `json:"answered_today"`
 Failed int `json:"failed_today"`
 Productive int `json:"evidence_actions_today"`
 LatestOutcome string `json:"latest_outcome,omitempty"`
 LatestModel string `json:"latest_model,omitempty"`
 RetryAt int64 `json:"retry_at,omitempty"`
}
func extraProviderPath(provider string)string{
 if provider!="groq"&&provider!="google"{return ""}
 path:=researchProviderConfigPath();if path==""{return ""};return filepath.Join(filepath.Dir(path),"provider-"+provider+".json")
}
func directResearchModels(provider string)[]string{
 switch provider{case "groq":return []string{"openai/gpt-oss-120b","openai/gpt-oss-20b"};case "google":return []string{"gemini-2.5-flash","gemini-2.5-flash-lite","gemini-3-flash-preview"}}
 return nil
}
func freeDirectModel(provider,model string)bool{
 switch provider{
 case "groq":return model=="openai/gpt-oss-120b"||model=="openai/gpt-oss-20b"
 case "google":return model=="gemini-2.5-flash"||model=="gemini-2.5-flash-lite"||model=="gemini-3-flash-preview"
 };return false
}
func extraProviderConfigs()[]researchProviderConfig{
 out:=[]researchProviderConfig{}
 for _,provider:=range []string{"groq","google"}{
  path:=extraProviderPath(provider);if path==""{continue}
  if c,err:=readResearchProviderConfig(path);err==nil&&c.Provider==provider&&validateResearchProviderConfig(c)==nil{out=append(out,c)}
 };return out
}
func configuredResearchProviders(primary researchProviderConfig)[]researchProviderConfig{
 out:=[]researchProviderConfig{}
 if validateResearchProviderConfig(primary)==nil{out=append(out,primary)}
 // Never automatically switch from an explicitly authorised paid account
 // to a differently configured payment policy or vice versa.
 if !primary.Paid{out=append(out,extraProviderConfigs()...)}
 return out
}
func loadResearchPlanningConfig()(researchProviderConfig,error){
 c,err:=loadResearchProviderConfig()
 if err==nil{return c,nil}
 extras:=extraProviderConfigs();if len(extras)>0{return extras[0],nil}
 return c,err
}
func(r *researchService) providerDailyCalls(ctx context.Context,provider string)(int,error){
 var n int;err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_api_usage WHERE provider=? AND day=?",provider,time.Now().UTC().Format("2006-01-02")).Scan(&n);return n,err
}
func(r *researchService) availableResearchProviders(ctx context.Context,primary researchProviderConfig)([]researchProviderConfig,error){
 type scored struct{c researchProviderConfig;score float64}
 list:=[]scored{};seen:=map[string]bool{}
 for _,c:=range configuredResearchProviders(primary){
  if seen[c.Provider]{continue};seen[c.Provider]=true
  n,err:=r.providerDailyCalls(ctx,c.Provider);if err!=nil{return nil,err}
  if c.allowanceReached(n){continue}
  reason,err:=r.providerReady(ctx,c);if err!=nil{return nil,err};if reason!=""{continue}
  var a,s int64
  key:=c.Provider+":"+c.Model;if c.Provider=="openrouter"{key=c.Model}
  err=r.db.QueryRowContext(ctx,"SELECT attempts,successes FROM research_provider_health WHERE model=?",key).Scan(&a,&s)
  if err!=nil&&!errors.Is(err,sql.ErrNoRows){return nil,err}
  score:=float64(s+1)/float64(a+2)
  var decisions,productive int64
  err=r.db.QueryRowContext(ctx,`SELECT COUNT(*),COALESCE(SUM(CASE WHEN s.state='completed' AND s.kind IN ('hypothesis','sample','compare','correlate','diagnostic_correlate','experiment','evidence_field') AND CASE WHEN s.kind='evidence_field' THEN json_valid(s.result) AND s.result NOT IN ('[]','null') WHEN s.kind='sample' THEN CASE WHEN json_valid(s.result) THEN COALESCE(json_extract(s.result,'$.decoded'),0)>0 ELSE 0 END ELSE 1 END THEN 1 ELSE 0 END),0) FROM research_step_provider p JOIN research_objective_steps s ON s.id=p.step_id WHERE p.provider=? AND datetime(s.created_at)>datetime('now','-7 days')`,c.Provider).Scan(&decisions,&productive)
  if err!=nil{return nil,err}
  score=0.5*score+0.5*float64(productive+1)/float64(decisions+2)
  list=append(list,scored{c,score})
 }
 sort.SliceStable(list,func(i,j int)bool{return list[i].score>list[j].score})
 out:=[]researchProviderConfig{};for _,v:=range list{out=append(out,v.c)};return out,nil
}
func(r *researchService) providerCards(ctx context.Context)([]researchPoolCard,error){
 primary,_:=loadResearchProviderConfig()
 out:=[]researchPoolCard{}
 for _,c:=range configuredResearchProviders(primary){
  duplicate:=false;for _,v:=range out{if v.Provider==c.Provider{duplicate=true}};if duplicate{continue}
  n,err:=r.providerDailyCalls(ctx,c.Provider);if err!=nil{return nil,err}
  state:="Ready";reason,err:=r.providerReady(ctx,c);if err!=nil{return nil,err}
  if c.allowanceReached(n){state="Daily limit reached"}else if reason!=""{state="Cooling down"}
  card:=researchPoolCard{Provider:c.Provider,Model:c.Model,State:state,DailyLimit:c.DailyLimit,Calls:n,Paid:c.Paid}
  day:=time.Now().UTC().Format("2006-01-02")
  if err=r.db.QueryRowContext(ctx,"SELECT COALESCE(SUM(CASE WHEN state='completed' THEN 1 ELSE 0 END),0),COALESCE(SUM(CASE WHEN state='failed' THEN 1 ELSE 0 END),0) FROM research_api_usage WHERE provider=? AND day=?",c.Provider,day).Scan(&card.Answered,&card.Failed);err!=nil{return nil,err}
  if err=r.db.QueryRowContext(ctx,`SELECT COUNT(*) FROM research_step_provider p JOIN research_objective_steps s ON s.id=p.step_id WHERE p.provider=? AND s.day=? AND s.state='completed' AND s.kind IN ('hypothesis','sample','compare','correlate','diagnostic_correlate','experiment','evidence_field') AND CASE WHEN s.kind='evidence_field' THEN json_valid(s.result) AND s.result NOT IN ('[]','null') WHEN s.kind='sample' THEN CASE WHEN json_valid(s.result) THEN COALESCE(json_extract(s.result,'$.decoded'),0)>0 ELSE 0 END ELSE 1 END`,c.Provider,day).Scan(&card.Productive);err!=nil{return nil,err}
  // The most recent model is separate from the preferred model; fallbacks
  // may differ. All values come from the existing local health ledger.
  prefix:=c.Provider+":"
  if c.Provider=="openrouter"{prefix=""}
  err=r.db.QueryRowContext(ctx,`SELECT model,outcome FROM research_provider_health WHERE (substr(model,1,length(?))=? AND ?!='') OR (?='' AND instr(model,':')=0) OR (?='' AND model LIKE '%:free') ORDER BY updated_at DESC LIMIT 1`,prefix,prefix,prefix,prefix,prefix).Scan(&card.LatestModel,&card.LatestOutcome)
  if err!=nil&&!errors.Is(err,sql.ErrNoRows){return nil,err}
  card.LatestModel=strings.TrimPrefix(card.LatestModel,prefix)
  if state=="Cooling down"{
   var circuit,modelUntil int64
   err=r.db.QueryRowContext(ctx,"SELECT COALESCE(MAX(until_unix),0) FROM research_provider_circuit WHERE provider=?",c.Provider).Scan(&circuit);if err!=nil{return nil,err}
   models:=[]string{c.Model};if c.Provider=="openrouter"&&!c.Paid{models=researchProviderOrder(c.Model)}else if !c.Paid{models=directResearchModels(c.Provider)}
   for _,m:=range models{
    var until int64;err=r.db.QueryRowContext(ctx,"SELECT cooldown_until FROM research_provider_health WHERE model=?",prefix+m).Scan(&until)
    if err!=nil&&!errors.Is(err,sql.ErrNoRows){return nil,err}
    if until>0&&(modelUntil==0||until<modelUntil){modelUntil=until}
   }
   card.RetryAt=modelUntil;if circuit>card.RetryAt{card.RetryAt=circuit}
  }
  out=append(out,card)
 }
 sort.SliceStable(out,func(i,j int)bool{rank:=map[string]int{"groq":0,"google":1,"openrouter":2};return rank[out[i].Provider]<rank[out[j].Provider]})
 return out,nil
}
func(r *researchService) chooseResearchProvider(ctx context.Context)(researchProviderConfig,string,error){
 primary,err:=loadResearchPlanningConfig();if err!=nil{return primary,"AI provider not configured",nil}
 list,err:=r.availableResearchProviders(ctx,primary);if err!=nil{return primary,"",err}
 if len(list)==0{return primary,"All configured providers cooling down or at daily limit",nil}
 return list[0],"",nil
}
// Extra provider configuration uses the existing loopback-only admin proxy.
// The free-only claim is conditional on the account having no paid billing.
func(r *researchService) saveExtraProvider(c researchProviderConfig,remove bool)error{
 path:=extraProviderPath(c.Provider);if path==""{return errors.New("Private provider storage unavailable")}
 if remove{err:=os.Remove(path);if os.IsNotExist(err){return nil};return err}
 if c.Key==""{if old,err:=readResearchProviderConfig(path);err==nil{c.Key=old.Key}}
 c.Key=strings.TrimSpace(c.Key)
 if err:=validateResearchProviderConfig(c);err!=nil{return err}
 return saveResearchProviderConfig(path,c)
}
var _=json.Valid
