package main

import (
 "encoding/json"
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

func proxyResearchProviderAdmin(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if !researchAdminLoopback(req){writeJSON(w,403,map[string]string{"error":"Use the local SSH tunnel to edit provider settings"});return}
 if req.Method!=http.MethodGet&&req.Method!=http.MethodPost{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 if req.Method==http.MethodPost&&(req.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(req.Header.Get("Content-Type"),"application/json")){writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 select{case researchProxySlots<-struct{}{}:defer func(){<-researchProxySlots}();default:writeJSON(w,503,map[string]string{"error":"Research service busy"});return}
 upstream,err:=http.NewRequestWithContext(req.Context(),req.Method,"http://localhost/internal/provider-admin",http.MaxBytesReader(w,req.Body,4096))
 if err!=nil{writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 upstream.Header.Set("X-Research-Control","1");upstream.Header.Set("Content-Type","application/json")
 response,err:=researchProxyClient.Do(upstream)
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Research service unavailable"});return}
 defer response.Body.Close()
 data,err:=io.ReadAll(io.LimitReader(response.Body,8193))
 if err!=nil||len(data)>8192{writeJSON(w,503,map[string]string{"error":"Provider settings unavailable"});return}
 w.Header().Set("Content-Type","application/json");w.WriteHeader(response.StatusCode);_,_=w.Write(data)
}

func(r *researchService) handleProviderAdmin(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if req.Method==http.MethodGet{writeJSON(w,200,researchProviderPublicSettings());return}
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 var input struct{
 Provider string `json:"provider"`
 Model string `json:"model"`
 Key string `json:"key"`
 Paid bool `json:"paid_authorised"`
 DailyLimit int `json:"daily_limit"`
 }
 dec:=json.NewDecoder(http.MaxBytesReader(w,req.Body,4096));dec.DisallowUnknownFields()
 if dec.Decode(&input)!=nil||dec.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Invalid configuration"});return}
 r.mu.Lock();defer r.mu.Unlock()
 if r.enabled||r.cancel!=nil{writeJSON(w,409,map[string]string{"error":"Disable automatic discovery and wait for the current operation to stop first"});return}
 path:=researchProviderConfigPath();if path==""{writeJSON(w,503,map[string]string{"error":"Private provider storage unavailable"});return}
 c:=researchProviderConfig{Provider:input.Provider,Model:strings.TrimSpace(input.Model),Key:strings.TrimSpace(input.Key),Paid:input.Paid,DailyLimit:input.DailyLimit}
 if c.Key==""{old,_:=loadResearchProviderConfig();if old.Provider==c.Provider{c.Key=old.Key}}
 if err:=validateResearchProviderConfig(c);err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return}
 if err:=saveResearchProviderConfig(path,c);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save provider configuration"});return}
 writeJSON(w,200,researchProviderPublicSettings())
}
