package main

import (
 "context"
 "database/sql"
 "errors"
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
 timer:=time.NewTimer(researchStartupDelay);defer timer.Stop()
 select{case <-ctx.Done():return nil;case <-timer.C:}
 source,err:=sql.Open("sqlite3",sourcePath+"?mode=ro&_query_only=1&_busy_timeout=500");if err!=nil{return err}
 defer source.Close();source.SetMaxOpenConns(1)
 if err=source.PingContext(ctx);err!=nil{return err}
 path:=os.Getenv("CAN_RESEARCH_DB");if path==""{path="/var/lib/can-research/research.db"}
 r,err:=openResearch(path,source);if err!=nil{return err};defer r.db.Close()
 if err=os.Remove(researchSocket);err!=nil&&!os.IsNotExist(err){return err}
 listener,err:=net.Listen("unix",researchSocket);if err!=nil{return err}
 defer listener.Close()
 if err=os.Chmod(researchSocket,0600);err!=nil{return err}
 mux:=http.NewServeMux();mux.HandleFunc("/api/research/status",r.handle)
 mux.HandleFunc("/internal/validated-decoders",r.handleRegisteredDecoders)
 server:=&http.Server{Handler:mux,ReadHeaderTimeout:2*time.Second,ReadTimeout:5*time.Second,WriteTimeout:6*time.Second,IdleTimeout:5*time.Second,MaxHeaderBytes:8192}
 done:=make(chan struct{})
 go func(){defer close(done);r.run(ctx)}()
 served:=make(chan error,1);go func(){served<-server.Serve(listener)}()
 select{case <-ctx.Done():case err=<-served:stop()}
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
 if r.Method==http.MethodGet{writeJSON(w,200,map[string]any{"state":"starting","ready":false,"llm_activity":"Independent research service unavailable or starting"});return}
 writeJSON(w,503,map[string]string{"error":"Independent research service unavailable"});return
 }
 defer response.Body.Close()
 data,err:=io.ReadAll(io.LimitReader(response.Body,128*1024+1))
 if err!=nil||len(data)>128*1024{log.Printf("Research response unavailable");writeJSON(w,503,map[string]string{"error":"Research response unavailable"});return}
 w.Header().Set("Content-Type","application/json");w.WriteHeader(response.StatusCode);_,_=w.Write(data)
}
