package main

import (
 "context"
 "encoding/json"
 "io"
 "net"
 "net/http"
 "time"
)

type researchCoreHealth struct {
 Active bool `json:"active"`
 Backlog int64 `json:"backlog"`
 ReceiverError bool `json:"receiver_error"`
}
func(a *App) handleResearchCoreHealth(w http.ResponseWriter,r *http.Request){
 host,_,err:=net.SplitHostPort(r.RemoteAddr)
 if err!=nil||net.ParseIP(host)==nil||!net.ParseIP(host).IsLoopback(){http.Error(w,"Local only",403);return}
 if r.Method!=http.MethodGet{http.Error(w,"GET required",405);return}
 h:=researchCoreHealth{}
 for _,name:=range []string{"can0","can1"}{
 s:=a.capture.getStatusForInterface(name)
 if !s.Running{continue}
 h.Active=true
 if n:=s.FramesQueued-s.FramesSaved;n>0{h.Backlog+=n}
 h.ReceiverError=h.ReceiverError||s.Error!=""
 }
 w.Header().Set("Cache-Control","no-store")
 writeJSON(w,200,h)
}
var researchHealthClient=&http.Client{Timeout:250*time.Millisecond,Transport:&http.Transport{DisableKeepAlives:true},CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
func probeResearchCore(ctx context.Context,recovering bool)(researchCoreHealth,string){
 var h researchCoreHealth
 start:=time.Now()
 req,err:=http.NewRequestWithContext(ctx,http.MethodGet,"http://127.0.0.1:8090/api/research/core-health",nil)
 if err!=nil{return h,"Core health probe unavailable"}
 res,err:=researchHealthClient.Do(req)
 if err!=nil{return h,"Core service slow or unavailable"}
 defer res.Body.Close()
 if res.StatusCode!=200||json.NewDecoder(io.LimitReader(res.Body,2048)).Decode(&h)!=nil{return h,"Core health probe unavailable"}
 threshold:=150*time.Millisecond
 backlog:=int64(512)
 if recovering{threshold=100*time.Millisecond;backlog=128}
 if time.Since(start)>=threshold{return h,"Core service response latency"}
 if h.ReceiverError{return h,"CAN receiver reporting an error"}
 if h.Backlog>=backlog{return h,"CAN capture write backlog"}
 return h,""
}
