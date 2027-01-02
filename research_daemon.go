package main

import (
 "context"
 "database/sql"
 "errors"
 "encoding/json"
 "strings"
 "sync/atomic"
 "io"
 "log"
 "net"
 "net/http"
 "os"
 "os/signal"
 "syscall"
 "time"
)

const researchSocket="/run/can-research/control.sock"

// The research daemon uses the same binary but never initialises the core
// application, CAN interfaces, capture manager or mileage services.
func runResearchDaemon(sourcePath string)error{
 if os.Geteuid()==0{return errors.New("research daemon must not run as root")}
 ctx,stop:=signal.NotifyContext(context.Background(),syscall.SIGINT,syscall.SIGTERM);defer stop()
 var startup atomic.Value
 startup.Store(researchStartupStatus{Reason:"Initialising research database"})
 source,err:=sql.Open("sqlite3",sourcePath+"?mode=ro&_query_only=1&_busy_timeout=500");if err!=nil{return err}
 defer source.Close();source.SetMaxOpenConns(1)
 if err:=migrateProviderCredentials();err!=nil{log.Print("Existing provider credential migration unsuccessful; previous files retained")}
 path:=os.Getenv("CAN_RESEARCH_DB");if path==""{path="/var/lib/can-research/research.db"}
 r,err:=openResearch(path,source);if err!=nil{return err};defer r.db.Close()
 if err=os.Remove(researchSocket);err!=nil&&!os.IsNotExist(err){return err}
 listener,err:=net.Listen("unix",researchSocket);if err!=nil{return err}
 defer listener.Close()
 if err=os.Chmod(researchSocket,0600);err!=nil{return err}
 var ready atomic.Bool
 mux:=http.NewServeMux();mux.HandleFunc("/api/research/status",func(w http.ResponseWriter,req *http.Request){
 if ready.Load(){r.handle(w,req);return}
 state:=startup.Load().(researchStartupStatus)
 r.handleResearchWarmupStatus(w,req,state)
 })
 mux.HandleFunc("/internal/decision-export",func(w http.ResponseWriter,req *http.Request){r.handleDecisionExport(w,req,path)})
 mux.HandleFunc("/internal/validated-decoders",r.handleRegisteredDecoders)
 mux.HandleFunc("/internal/provider-admin",func(w http.ResponseWriter,req *http.Request){if !ready.Load(){writeJSON(w,503,map[string]string{"error":"Research waiting for startup checks"});return};r.handleProviderAdmin(w,req)})
 mux.HandleFunc("/internal/exchange",func(w http.ResponseWriter,req *http.Request){if !ready.Load(){writeJSON(w,503,map[string]string{"error":"Research warming up"});return};r.handleResearchExchange(w,req)})
 mux.HandleFunc("/internal/notifications",func(w http.ResponseWriter,req *http.Request){if !ready.Load(){writeJSON(w,503,map[string]string{"error":"Research warming up"});return};r.handleResearchNotifications(w,req)})
 server:=&http.Server{Handler:mux,ReadHeaderTimeout:2*time.Second,ReadTimeout:5*time.Second,WriteTimeout:6*time.Second,IdleTimeout:5*time.Second,MaxHeaderBytes:8192}
 done:=make(chan struct{})
 go func(){defer close(done)
 ticker:=time.NewTicker(time.Second);defer ticker.Stop()
 var gate researchStartupGate
 for {
 if ctx.Err()!=nil{return}
 reason:=researchResourceReasonWithRecovery(true)
 if reason==""{_,reason=probeResearchCore(ctx,true)}
 if reason==""{
 check,cancel:=context.WithTimeout(ctx,750*time.Millisecond)
 if err:=source.PingContext(check);err!=nil{reason="Waiting for source database"}
 cancel()
 }
 state,healthy:=gate.observe(time.Now(),reason)
 startup.Store(state)
 if healthy{break}
 select{case <-ctx.Done():return;case <-ticker.C:}
 }
 ready.Store(true)
 r.run(ctx)
 }()
 served:=make(chan error,1);go func(){served<-server.Serve(listener)}()
 select{case <-ctx.Done():case err=<-served:stop();}
 shutdown,cancel:=context.WithTimeout(context.Background(),8*time.Second);defer cancel()
 _=server.Shutdown(shutdown)
 select{case <-done:case <-shutdown.Done():return shutdown.Err()}
 if errors.Is(err,http.ErrServerClosed){return nil};return err
}

// Only the Research Centre uses this proxy. All core routes bypass it.
var researchProxyClient=&http.Client{
 Timeout:5*time.Second,
 Transport:&http.Transport{DisableKeepAlives:true,DialContext:func(ctx context.Context,_,_ string)(net.Conn,error){
 return (&net.Dialer{Timeout:250*time.Millisecond}).DialContext(ctx,"unix",researchSocket)
 }},
 CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse},
}
var researchProxySlots=make(chan struct{},2)
func proxyResearchStatus(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if r.Method!=http.MethodGet&&r.Method!=http.MethodPost{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 select{case researchProxySlots<-struct{}{}:defer func(){<-researchProxySlots}();default:writeJSON(w,503,map[string]string{"error":"Research service busy"});return}
 req,err:=http.NewRequestWithContext(r.Context(),r.Method,"http://localhost/api/research/status",http.MaxBytesReader(w,r.Body,1024))
 if err!=nil{writeJSON(w,400,map[string]string{"error":"Invalid research request"});return}
 req.Header.Set("Content-Type",r.Header.Get("Content-Type"));req.Header.Set("X-Research-Control",r.Header.Get("X-Research-Control"))
 response,err:=researchProxyClient.Do(req)
 if err!=nil{
 if r.Method==http.MethodGet{writeJSON(w,200,map[string]any{"state":"unavailable","ready":false,"llm_activity":"Independent research service unavailable or initialising control interface"});return}
 writeJSON(w,503,map[string]string{"error":"Independent research service unavailable"});return
 }
 defer response.Body.Close()
 data,err:=io.ReadAll(io.LimitReader(response.Body,128*1024+1))
 if err!=nil||len(data)>128*1024{log.Printf("Research response unavailable");writeJSON(w,503,map[string]string{"error":"Research response unavailable"});return}
 w.Header().Set("Content-Type","application/json");w.WriteHeader(response.StatusCode);_,_=w.Write(data)
}

// Warmup exposes only the persistent enable preference. No investigation,
// source query, experiment, or script may run before the startup deadline.
type researchStartupStatus struct {
 Reason string
 Seconds int64
 Checking bool
}
const researchStartupStable=5*time.Second
type researchStartupGate struct{since time.Time}
func(g *researchStartupGate) observe(now time.Time,reason string)(researchStartupStatus,bool){
 if reason!=""{g.since=time.Time{};return researchStartupStatus{Reason:reason},false}
 if g.since.IsZero(){g.since=now}
 remaining:=researchStartupStable-now.Sub(g.since)
 if remaining<=0{return researchStartupStatus{Checking:true},true}
 return researchStartupStatus{Checking:true,Seconds:int64((remaining+time.Second-1)/time.Second)},false
}
// Retain the deadline helper for existing isolated control tests.
func(r *researchService) handleResearchWarmup(w http.ResponseWriter,req *http.Request,readyAt time.Time){
 remaining:=int64(time.Until(readyAt).Seconds()+0.999);if remaining<0{remaining=0}
 r.handleResearchWarmupStatus(w,req,researchStartupStatus{Seconds:remaining,Checking:true})
}
func(r *researchService) handleResearchWarmupStatus(w http.ResponseWriter,req *http.Request,state researchStartupStatus){
 w.Header().Set("Cache-Control","no-store")
 if req.Method==http.MethodPost{
 if !strings.HasPrefix(req.Header.Get("Content-Type"),"application/json")||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 var input struct{Enabled *bool `json:"enabled"`}
 dec:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));dec.DisallowUnknownFields()
 if dec.Decode(&input)!=nil||dec.Decode(new(any))!=io.EOF||input.Enabled==nil{writeJSON(w,400,map[string]string{"error":"Only the enable preference can be changed during startup"});return}
 ctx,cancel:=context.WithTimeout(req.Context(),2*time.Second);defer cancel()
 if err:=r.setEnabled(ctx,*input.Enabled);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save setting"});return}
 }else if req.Method!=http.MethodGet{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 r.mu.Lock();enabled:=r.enabled;r.mu.Unlock()
 writeJSON(w,200,map[string]any{"state":"starting","ready":false,"control_ready":true,"enabled":enabled,"startup_seconds":state.Seconds,"startup_checking":state.Checking,"startup_reason":state.Reason,"server_time":time.Now().Unix(),"llm_activity":"Research is checking startup readiness; your preference is saved."})
}
