package main

import (
 "context"
 "database/sql"
 "log"
 "net/http"
 "sync"
 "time"
)

// Research must never be a dependency of HTTP, receiver or mileage startup.
const researchStartupDelay = 2*time.Minute

type deferredResearch struct {
 mu sync.RWMutex
 service *researchService
 failed bool
}

func (d *deferredResearch) run(ctx context.Context, path string, delay time.Duration) {
 timer:=time.NewTimer(delay);defer timer.Stop()
 select{case <-ctx.Done():return;case <-timer.C:}
 // Separate read-only connection avoids monopolising the capture writer pool.
 source,err:=sql.Open("sqlite3",path+"?mode=ro&_query_only=1&_busy_timeout=1000")
 if err!=nil{d.fail(err);return}
 defer source.Close()
 source.SetMaxOpenConns(1)
 r,err:=openResearch(path+".research.db",source)
 if err!=nil{d.fail(err);return}
 d.mu.Lock();d.service=r;d.mu.Unlock()
 defer func(){d.mu.Lock();d.service=nil;d.mu.Unlock();r.db.Close()}()
 r.run(ctx)
}

func(d *deferredResearch) fail(err error){
 d.mu.Lock();d.failed=true;d.mu.Unlock()
 log.Printf("Research unavailable: %v",err)
}

func(d *deferredResearch) handle(w http.ResponseWriter,r *http.Request){
 d.mu.RLock();defer d.mu.RUnlock()
 if d.service!=nil{d.service.handle(w,r);return}
 w.Header().Set("Cache-Control","no-store")
 state:="starting";if d.failed{state="worker_error"}
 if r.Method!=http.MethodGet{writeJSON(w,503,map[string]string{"error":"Research settings not ready"});return}
 writeJSON(w,200,map[string]any{"state":state,"ready":false})
}
