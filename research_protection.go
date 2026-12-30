package main

import (
 "context"
 "os"
 "runtime"
 "strconv"
 "strings"
 "time"
)

// Conservative default: do not run automatic research in VAN mode, even
// when stationary. A missing mode or resource reading fails closed.
func researchPauseReason() string {
 mode,err:=readMileageMode()
 if err!=nil||mode!="HOME"{return "Vehicle mode or unknown operating mode"}
 return researchResourceReason()
}
func researchResourceReason()string{
 b,err:=os.ReadFile("/proc/meminfo");if err!=nil{return "Memory monitoring unavailable"}
 available:=int64(-1)
 for _,line:=range strings.Split(string(b),"\n"){
 f:=strings.Fields(line);if len(f)>=2&&f[0]=="MemAvailable:"{available,err=strconv.ParseInt(f[1],10,64);if err!=nil{available=-1};break}
 }
 if available<0{return "Memory monitoring unavailable"}
 if available<256*1024{return "Low available memory"}
 b,err=os.ReadFile("/proc/loadavg");if err!=nil{return "CPU monitoring unavailable"}
 f:=strings.Fields(string(b));if len(f)==0{return "CPU monitoring unavailable"}
 load,err:=strconv.ParseFloat(f[0],64);if err!=nil{return "CPU monitoring unavailable"}
 if load>=float64(runtime.NumCPU())*0.65{return "High system load"}
 b,err=os.ReadFile("/sys/class/thermal/thermal_zone0/temp");if err!=nil{return "Temperature monitoring unavailable"}
 temp,err:=strconv.Atoi(strings.TrimSpace(string(b)));if err!=nil{return "Temperature monitoring unavailable"}
 if temp>=70000{return "High processor temperature"}
 return ""
}

// Cancellation is cooperative; the isolated script runner also removes its
// container on cancellation. This is not a real-time performance guarantee.
func(r *researchService) guardedCycle(parent context.Context,work func(context.Context)){
 ctx,cancel:=context.WithCancel(parent);defer cancel()
 reason:=researchPauseReason()
 if reason!=""{r.setProtection(reason);return}
 r.setProtection("")
 done:=make(chan struct{})
 go func(){
 defer close(done)
 tick:=time.NewTicker(time.Second);defer tick.Stop()
 for{select{
 case <-ctx.Done():return
 case <-tick.C:
 if why:=researchPauseReason();why!=""{cancel();r.setProtection(why);return}
 }}
 }()
 work(ctx)
 cancel()
 <-done
}
func(r *researchService) setProtection(reason string){
 r.mu.Lock();defer r.mu.Unlock()
 r.protection=reason
}
