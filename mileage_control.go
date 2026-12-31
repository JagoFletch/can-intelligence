package main

import (
 "bufio"
 "encoding/json"
 "io"
 "net"
 "net/http"
 "time"
)

func handleMileageShift(w http.ResponseWriter,r *http.Request) {
 host,_,err:=net.SplitHostPort(r.RemoteAddr)
 ip:=net.ParseIP(host)
 if err!=nil||ip==nil||(!ip.IsLoopback()&&(!ip.IsPrivate()||r.Header.Get("X-CAN-Intelligence-Client")!="headunit"||r.Header.Get("Origin")!="")) {http.Error(w,"Local head unit only",403);return}
 var body map[string]interface{}
 if r.Method=="GET" {body=map[string]interface{}{"action":"status"}} else if r.Method=="POST" {
  if r.Header.Get("Content-Type")!="application/json" || r.Header.Get("Origin")!="" {http.Error(w,"JSON request required",http.StatusForbidden);return}
  if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,16384)).Decode(&body);err!=nil {http.Error(w,"Invalid request",400);return}
 } else {w.Header().Set("Allow","GET, POST");http.Error(w,"Method not allowed",405);return}
 c,err:=net.DialTimeout("unix","/run/mileage-logger/control.sock",time.Second)
 if err!=nil {writeJSON(w,503,map[string]string{"error":"Mileage logger unavailable"});return}
 defer c.Close()
 c.SetDeadline(time.Now().Add(12*time.Second))
 if err=json.NewEncoder(c).Encode(body);err!=nil {writeJSON(w,503,map[string]string{"error":"Mileage logger unavailable"});return}
 var result map[string]interface{}
 if err=json.NewDecoder(bufio.NewReader(io.LimitReader(c,65536))).Decode(&result);err!=nil {writeJSON(w,503,map[string]string{"error":"Mileage logger response unavailable; refresh state before retry"});return}
 status:=200
 if _,ok:=result["error"];ok {status=409}
 w.Header().Set("Cache-Control","no-store")
 writeJSON(w,status,result)
}
