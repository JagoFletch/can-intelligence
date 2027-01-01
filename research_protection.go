package main

import (
 "context"
 "os"
 "runtime"
 "strconv"
 "strings"
 "time"
)

func researchPauseReason() string { return researchResourceReason() }
func researchResourceReason()string{return researchResourceReasonWithRecovery(false)}
func researchResourceReasonWithRecovery(recovering bool)string{
 b,err:=os.ReadFile("/proc/meminfo");if err!=nil{return "Memory monitoring unavailable"}
 available:=int64(-1)
 for _,line:=range strings.Split(string(b),"\n"){
 f:=strings.Fields(line);if len(f)>=2&&f[0]=="MemAvailable:"{available,err=strconv.ParseInt(f[1],10,64);if err!=nil{available=-1};break}
 }
 if available<0{return "Memory monitoring unavailable"}
 minimum:=int64(256*1024);if recovering{minimum=320*1024}
 if available<minimum{return "Low available memory"}
 b,err=os.ReadFile("/proc/loadavg");if err!=nil{return "CPU monitoring unavailable"}
 f:=strings.Fields(string(b));if len(f)==0{return "CPU monitoring unavailable"}
 load,err:=strconv.ParseFloat(f[0],64);if err!=nil{return "CPU monitoring unavailable"}
 fraction:=0.65;if recovering{fraction=0.40}
 if load>=float64(runtime.NumCPU())*fraction{return "High system load"}
 b,err=os.ReadFile("/sys/class/thermal/thermal_zone0/temp");if err!=nil{return "Temperature monitoring unavailable"}
 temp,err:=strconv.Atoi(strings.TrimSpace(string(b)));if err!=nil{return "Temperature monitoring unavailable"}
 maximum:=70000;if recovering{maximum=60000}
 if temp>=maximum{return "High processor temperature"}
 return ""
}

// Cancellation is cooperative; the isolated script runner also removes its
// container on cancellation. This is not a real-time performance guarantee.
func(r *researchService) guardedCycle(parent context.Context,work func(context.Context)){
 ctx,cancel:=context.WithCancel(parent);defer cancel()
 reason:=researchPauseReason()
 if reason==""{_,reason=probeResearchCore(ctx,false)}
 if reason!=""{r.setProtection(reason);return}
 r.mu.Lock();recovering:=r.protection!="";r.mu.Unlock()
 if recovering{
 r.setProtection("Waiting for 30 seconds of healthy resources")
 tick:=time.NewTicker(time.Second);defer tick.Stop()
 healthySince:=time.Time{}
 for healthySince.IsZero()||time.Since(healthySince)<30*time.Second{
 why:=researchResourceReasonWithRecovery(true);if why==""{_,why=probeResearchCore(ctx,true)}
 if why!=""{r.setProtection(why);return}
 if healthySince.IsZero(){healthySince=time.Now()}
 select{case <-ctx.Done():return;case <-tick.C:}
 }
 }
 r.setProtection("")
 r.mu.Lock();r.cycleCancel=cancel;r.mu.Unlock()
 defer func(){r.mu.Lock();r.cycleCancel=nil;r.mu.Unlock()}()
 done:=make(chan struct{})
 go func(){
 defer close(done)
 tick:=time.NewTicker(time.Second);defer tick.Stop()
 for{select{
 case <-ctx.Done():return
 case <-tick.C:
 r.mu.Lock();active,e:=r.activeRun(ctx);enabled:=r.enabled;r.mu.Unlock()
 if !enabled||e!=nil||active!=nil{cancel();return}
 why:=researchPauseReason();if why==""{_,why=probeResearchCore(ctx,false)}
 if why!=""{cancel();r.setProtection(why);return}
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
