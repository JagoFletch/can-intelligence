package main

import (
 "encoding/json"
 "context"
 "time"
 "io"
 "net"
 "net/http"
 "strings"
)

func researchAdminLoopback(req *http.Request)bool{
 host,_,err:=net.SplitHostPort(req.RemoteAddr)
 if err!=nil||net.ParseIP(host)==nil||!net.ParseIP(host).IsLoopback(){return false}
 // Reject DNS rebinding and forwarded requests. Use a direct SSH tunnel.
 host,_,err=net.SplitHostPort(req.Host)
 if err!=nil||net.ParseIP(host)==nil||!net.ParseIP(host).IsLoopback(){return false}
 return req.Header.Get("Forwarded")==""&&req.Header.Get("X-Forwarded-For")==""&&req.Header.Get("X-Forwarded-Host")==""
}

// Direct LAN administration is intentionally permitted by the user.
// Do not expose this endpoint through port forwarding or public networks.
// Verify both ends of the connection, Host and browser Origin, and reject
// forwarded requests. This is not user authentication or transport encryption.
func researchAdminLAN(req *http.Request)bool{
 if req.Header.Get("Forwarded")!=""||req.Header.Get("X-Forwarded-For")!=""||req.Header.Get("X-Forwarded-Host")!=""||req.Header.Get("X-Real-IP")!=""{return false}
 remote,_,err:=net.SplitHostPort(req.RemoteAddr);if err!=nil{return false}
 ip:=net.ParseIP(remote);if ip==nil||!(ip.IsPrivate()||ip.IsLinkLocalUnicast()||ip.IsLoopback()){return false}
 host,port,err:=net.SplitHostPort(req.Host);if err!=nil||port!="8090"{return false}
 // Match a real local interface, or the fixed local host names.
 names,ips:=localResearchNames()
 allowed:=false
 for _,n:=range names{if strings.EqualFold(host,n){allowed=true;break}}
 for _,local:=range ips{if local.Equal(net.ParseIP(host)){allowed=true;break}}
 if !allowed{return false}
 // A LAN address alone does not establish same-subnet access.
 if !ip.IsLoopback(){
  localSubnet:=false
  addrs,e:=net.InterfaceAddrs();if e!=nil{return false}
  for _,a:=range addrs{if _,network,e:=net.ParseCIDR(a.String());e==nil&&network.Contains(ip){localSubnet=true;break}}
  if !localSubnet{return false}
 }
 if req.Method==http.MethodPost&&req.Header.Get("Origin")!="http://"+req.Host{return false}
 if site:=req.Header.Get("Sec-Fetch-Site");site!=""&&site!="same-origin"&&site!="none"{return false}
 return true
}
func proxyResearchProviderAdmin(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if !researchAdminLoopback(req)&&!researchAdminLAN(req){writeJSON(w,403,map[string]string{"error":"Open the dashboard directly on the Pi local network to change API keys"});return}
 if req.Method!=http.MethodGet&&req.Method!=http.MethodPost{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 if req.Method==http.MethodPost&&(req.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(req.Header.Get("Content-Type"),"application/json")){writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 select{case researchProxySlots<-struct{}{}:defer func(){<-researchProxySlots}();default:writeJSON(w,503,map[string]string{"error":"Research service busy"});return}
 target:="http://localhost/internal/provider-admin"
 if req.Method==http.MethodGet&&req.URL.Query().Get("models")=="1"{target+="?models=1"}
 upstream,err:=http.NewRequestWithContext(req.Context(),req.Method,target,http.MaxBytesReader(w,req.Body,4096))
 if err!=nil{writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 upstream.Header.Set("X-Research-Control","1");upstream.Header.Set("Content-Type","application/json")
 response,err:=researchProxyClient.Do(upstream)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Research service unavailable"});return}
 defer response.Body.Close()
 data,err:=io.ReadAll(io.LimitReader(response.Body,65537))
 if err!=nil||len(data)>65536{writeJSON(w,503,map[string]string{"error":"Provider settings unavailable"});return}
 w.Header().Set("Content-Type","application/json");w.WriteHeader(response.StatusCode);_,_=w.Write(data)
}

func(r *researchService) handleProviderAdmin(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if req.Method==http.MethodGet{
 if req.URL.Query().Get("models")=="1"{
 r.mu.Lock();busy:=r.enabled||r.cancel!=nil;r.mu.Unlock()
 if busy{writeJSON(w,409,map[string]string{"error":"Disable automatic discovery before refreshing model options"});return}
 settings:=researchProviderPublicSettings()
 options,err:=researchOpenRouterModels(req.Context(),settings.Paid)
 if err!=nil{writeJSON(w,503,map[string]string{"error":err.Error()});return}
 writeJSON(w,200,map[string]any{"models":options});return
 }
 writeJSON(w,200,researchProviderPublicSettings());return
 }
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 var input struct{
 Test bool `json:"test,omitempty"`
 Remove bool `json:"remove,omitempty"`
 Provider string `json:"provider"`
 Model string `json:"model"`
 Key string `json:"key"`
 Paid bool `json:"paid_authorised"`
 DailyLimit int `json:"daily_limit"`
 DailyBudgetPence int64 `json:"daily_budget_pence"`
 MonthlyBudgetPence int64 `json:"monthly_budget_pence"`
 ReservePence int64 `json:"reserve_pence"`
 }
 dec:=json.NewDecoder(http.MaxBytesReader(w,req.Body,4096));dec.DisallowUnknownFields()
 if dec.Decode(&input)!=nil||dec.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Invalid configuration"});return}
 if input.Test{
 if input.Remove||input.Model!=""||input.Key!=""||input.Paid||input.DailyLimit!=0||input.DailyBudgetPence!=0||input.MonthlyBudgetPence!=0||input.ReservePence!=0{writeJSON(w,400,map[string]string{"error":"Test the saved configuration only"});return}
 r.startProviderTest(w,req,input.Provider);return
 }
 r.mu.Lock();defer r.mu.Unlock()
 active,err:=r.activeRun(req.Context());if err!=nil||active!=nil{writeJSON(w,409,map[string]string{"error":"Finish the active test before saving"});return}
 if r.cancel!=nil||r.cycleCancel!=nil{
  if r.cancel!=nil{r.cancel()};if r.cycleCancel!=nil{r.cycleCancel()}
  writeJSON(w,409,map[string]string{"error":"Finishing current research operation","code":"research_draining"});return
 }
 path:=researchProviderConfigPath();if path==""{writeJSON(w,503,map[string]string{"error":"Private provider storage unavailable"});return}
 c:=researchProviderConfig{Provider:input.Provider,Model:strings.TrimSpace(input.Model),Key:strings.TrimSpace(input.Key),Paid:input.Paid,DailyLimit:input.DailyLimit,DailyBudgetPence:input.DailyBudgetPence,MonthlyBudgetPence:input.MonthlyBudgetPence,ReservePence:input.ReservePence}
 if c.Provider=="groq"||c.Provider=="google"{if err:=r.saveExtraProvider(c,input.Remove);err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return};r.signalResearchWork();writeJSON(w,200,map[string]bool{"saved":true});return}
 if input.Remove{writeJSON(w,400,map[string]string{"error":"Only additional providers can be removed here"});return}
 if c.Key==""{old,_:=loadResearchProviderConfig();if old.Provider==c.Provider{c.Key=old.Key}}
 if err:=validateResearchProviderConfig(c);err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return}
 if err:=saveResearchProviderConfig(path,c);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save provider configuration"});return}
 r.signalResearchWork();writeJSON(w,200,researchProviderPublicSettings())
}

func(r *researchService) startProviderTest(w http.ResponseWriter,req *http.Request,provider string){
 r.mu.Lock();defer r.mu.Unlock()
 if r.enabled||r.cancel!=nil{writeJSON(w,409,map[string]string{"error":"Disable automatic discovery and wait for the current operation to stop first"});return}
 config,err:=loadResearchProviderConfig();if provider=="groq"||provider=="google"{config,err=readResearchProviderConfig(extraProviderPath(provider));if err==nil{err=validateResearchProviderConfig(config)}};if err!=nil||(provider!=""&&config.Provider!=provider){writeJSON(w,400,map[string]string{"error":"Save provider settings first"});return}
 day:=time.Now().UTC().Format("2006-01-02")
 count,err:=r.providerDailyCalls(req.Context(),config.Provider)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Request allowance unavailable"});return}
 if config.allowanceReached(count){writeJSON(w,409,map[string]string{"error":"Daily AI request allowance reached"});return}
 result,err:=r.db.ExecContext(req.Context(),"INSERT INTO research_objective_steps(objective_id,kind,request,state,day) VALUES(0,'provider_test','{}','running',?)",day)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Could not reserve test request"});return}
 id,err:=result.LastInsertId();if err!=nil{writeJSON(w,503,map[string]string{"error":"Could not reserve test request"});return}
 _,_=r.db.ExecContext(req.Context(),"INSERT OR REPLACE INTO research_step_provider VALUES(?,?,?)",id,config.Provider,config.Model)
 // The short HTTP request only starts a bounded test. Its result is
 // persisted in the normal research history, not in a browser session.
 ctx,cancel:=context.WithTimeout(context.Background(),35*time.Second)
 r.cancel=cancel
 go r.executeProviderTest(ctx,cancel,id,config)
 writeJSON(w,202,map[string]any{"state":"running","test_id":id})
}

func(r *researchService) executeProviderTest(ctx context.Context,cancel context.CancelFunc,id int64,c researchProviderConfig){
 defer func(){cancel();r.mu.Lock();r.cancel=nil;r.mu.Unlock()}()
 state,outcome:="failed","Provider test unsuccessful"
 // The normal resource watchdog also covers this manually requested test.
 r.guardedCycle(ctx,func(cycle context.Context){
 finish:=r.beginActivity("llm")
 raw,err:=r.accountedProviderCall(context.WithValue(cycle,researchDecisionStepKey{},id),c,c.Model,`Return exactly the JSON object {"ok":true}. Do not include Markdown.`,"Connection test. No vehicle information is supplied.")
 finish()
 if err!=nil{outcome,_,_=providerOutcome(err);return}
 var answer struct{OK bool `json:"ok"`}
 if json.Unmarshal([]byte(raw),&answer)==nil&&answer.OK{state,outcome="completed","Connection successful; structured JSON received"}else{outcome="Provider answered but did not return expected structured data"}
 })
 if ctx.Err()!=nil&&state!="completed"{state,outcome="interrupted","Provider test interrupted"}
 save,stop:=context.WithTimeout(context.Background(),2*time.Second);defer stop()
 _,_=r.db.ExecContext(save,"UPDATE research_objective_steps SET state=?,result=? WHERE id=?",state,outcome,id)
}
