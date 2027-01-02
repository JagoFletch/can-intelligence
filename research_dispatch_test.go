package main
import("context";"testing";"time")
func TestResearchDispatchIdleBackoff(t *testing.T){
 d:=time.Duration(0)
 for _,want:=range []time.Duration{2,4,8,16,30,30}{d=researchNextIdle(d);if d!=want*time.Second{t.Fatalf("idle %v want %v",d,want*time.Second)}}
}
func TestResearchDispatchCoalescedWake(t *testing.T){
 r:=&researchService{wakeResearch:make(chan struct{},1)}
 r.signalResearchWork();r.signalResearchWork()
 if len(r.wakeResearch)!=1{t.Fatal("wakeups did not coalesce")}
 ctx,cancel:=context.WithTimeout(context.Background(),time.Second);defer cancel()
 if !r.waitForResearchWork(ctx,time.Minute){t.Fatal("wake did not interrupt idle wait")}
 cancel();if r.waitForResearchWork(ctx,time.Minute){t.Fatal("shutdown did not interrupt idle wait")}
}
