package main

import (
 "context"
 "errors"
 "log"
 "os"
 "time"
)

// A wakeup is only a hint: the persisted queues remain authoritative.
// Coalescing avoids a growing channel backlog when an operation is active.
func(r *researchService) signalResearchWork(){
 select{case r.wakeResearch<-struct{}{}:default:}
}
const researchIdleMin=2*time.Second
const researchIdleMax=30*time.Second
const researchWorkYield=200*time.Millisecond
const researchLocalBurst=4
func researchNextIdle(previous time.Duration)time.Duration{
 if previous<researchIdleMin{return researchIdleMin}
 if previous>=researchIdleMax/2{return researchIdleMax}
 return previous*2
}
func(r *researchService) waitForResearchWork(ctx context.Context,delay time.Duration)bool{
 timer:=time.NewTimer(delay);defer timer.Stop()
 select{case <-ctx.Done():return false;case <-r.wakeResearch:return true;case <-timer.C:return true}
}
func(r *researchService) run(ctx context.Context){
 idle:=time.Duration(0)
 localStreak:=0
 for ctx.Err()==nil{
  r.mu.Lock();enabled:=r.enabled;busy:=r.cancel!=nil||r.cycleCancel!=nil;r.mu.Unlock()
  if busy{if !r.waitForResearchWork(ctx,researchIdleMin){return};continue}
  // Disabled research does not run health checks or touch historical files.
  // The periodic fallback also tolerates missed external notifications.
  if !enabled{if !r.waitForResearchWork(ctx,researchIdleMax){return};idle=0;localStreak=0;continue}
  worked:=false
  local:=false
  ran:=false
  r.guardedCycle(ctx,func(work context.Context){
   ran=true
   r.mu.Lock();enabled:=r.enabled;active,activeErr:=r.activeRun(work);r.mu.Unlock()
   if !enabled||activeErr!=nil||active!=nil{return}
   // Pending controlled test evidence and reviewed scripts take precedence.
   if handled,err:=r.processExperiment(work);handled||err!=nil{
    worked=handled&&err==nil;local=worked
    reportResearchDispatchError("Experiment evidence",err);return
   }
   if image:=os.Getenv("CAN_RESEARCH_IMAGE");image!=""{
    if handled,err:=r.runObjectiveScript(work,researchSandbox{image:image});handled||err!=nil{
     worked=handled&&err==nil;local=worked
     reportResearchDispatchError("Objective script",err);return
    }
   }
   // Give the planner a turn after a short burst of productive local work.
   // If providers are unavailable, continue local work instead of waiting.
   if localStreak>=researchLocalBurst{
    if did,err:=r.dispatchPlanning(work);did||err!=nil{
     worked=did&&err==nil;reportResearchDispatchError("AI planning",err);return
    }
   }
   if handled,err:=r.localHypothesisStep(work);handled||err!=nil{
    if handled&&err==nil{worked=true;local=true;return}
    reportResearchDispatchError("Local hypothesis test",err)
    if work.Err()!=nil{return}
   }
   // One chunk, not an unbounded historical scan. Compare persisted progress
   // rather than treating a no-op index check as work.
   before,err:=r.evidenceDispatchMarker(work)
   if err==nil{
    finish:=r.showOperation("Indexing historical evidence",0)
    err=r.evidenceIndexStep(work);finish()
    if err==nil{
     after,e:=r.evidenceDispatchMarker(work);err=e
     if e==nil&&before!=after{worked=true;local=true}
    }
   }
   reportResearchDispatchError("Evidence index",err)
   if work.Err()!=nil{return}
   finish:=r.showOperation("Checking historical experiment comparisons",0)
   err=r.historicalComparisonStep(work);finish()
   reportResearchDispatchError("Historical comparison",err)
   if worked||work.Err()!=nil{return}
   if localStreak<researchLocalBurst{
    did,err:=r.dispatchPlanning(work);worked=did&&err==nil
    reportResearchDispatchError("AI planning",err)
   }
  })
  if ctx.Err()!=nil{return}
  if worked{
   idle=0
   if local{if localStreak<researchLocalBurst{localStreak++}}else{localStreak=0}
   // Yield briefly for other processes; never impose a 30-second gap on
   // completed work. The existing watchdog still checks before each task.
   if !r.waitForResearchWork(ctx,researchWorkYield){return}
   continue
  }
  if ran{localStreak=0}
  idle=researchNextIdle(idle)
  if !r.waitForResearchWork(ctx,idle){return}
 }
}
func reportResearchDispatchError(label string,err error){
 if err!=nil&&!errors.Is(err,context.Canceled){log.Printf("%s: %v",label,err)}
}
func(r *researchService) evidenceDispatchMarker(ctx context.Context)(string,error){
 var marker string
 err:=r.db.QueryRowContext(ctx,`SELECT COALESCE(group_concat(id||':'||state||':'||indexed,';'),'') FROM
 (SELECT id,state,indexed FROM research_evidence_files ORDER BY id)`).Scan(&marker)
 return marker,err
}
func(r *researchService) dispatchPlanning(ctx context.Context)(bool,error){
 if ctx.Err()!=nil{return false,ctx.Err()}
 // The opportunity broker and objective planner are serialised because
 // both own the same cancellation and activity state.
 if handled,err:=r.opportunityStep(ctx);handled||err!=nil{return handled,err}
 var before,after int64
 if err:=r.db.QueryRowContext(ctx,"SELECT COALESCE(MAX(id),0) FROM research_objective_steps").Scan(&before);err!=nil{return false,err}
 if err:=r.objectiveStep(ctx);err!=nil{return false,err}
 if err:=r.db.QueryRowContext(ctx,"SELECT COALESCE(MAX(id),0) FROM research_objective_steps").Scan(&after);err!=nil{return false,err}
 return after>before,nil
}
