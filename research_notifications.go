package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "io"
 "net/http"
 "strings"
 "time"
)

type researchNotice struct{
 ID int64 `json:"id"`
 Signal string `json:"signal"`
 Question string `json:"question"`
 Shown bool `json:"shown"`
}
type researchInbox struct{
 Limit int `json:"limit"`
 Items []researchNotice `json:"items"`
}
func initResearchNotifications(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_notification_settings(
 id INTEGER PRIMARY KEY CHECK(id=1),daily_limit INTEGER NOT NULL CHECK(daily_limit BETWEEN 0 AND 2));
 INSERT OR IGNORE INTO research_notification_settings VALUES(1,2);
 CREATE TABLE IF NOT EXISTS research_notification_delivery(
 observation_id INTEGER PRIMARY KEY,shown_at INTEGER NOT NULL);
 CREATE INDEX IF NOT EXISTS research_notification_delivery_time ON research_notification_delivery(shown_at);`)
 return err
}

func(r *researchService) notificationInbox(ctx context.Context)(researchInbox,error){
 var out researchInbox
 out.Items=[]researchNotice{}
 if err:=r.db.QueryRowContext(ctx,"SELECT daily_limit FROM research_notification_settings WHERE id=1").Scan(&out.Limit);err!=nil{return out,err}
 rows,err:=r.db.QueryContext(ctx,`SELECT o.id,p.signal,o.kind,CASE WHEN d.observation_id IS NULL THEN 0 ELSE 1 END
 FROM research_observations o JOIN research_objectives p ON p.id=o.objective_id
 LEFT JOIN research_notification_delivery d ON d.observation_id=o.id
 WHERE o.state='pending' ORDER BY p.priority DESC,o.id LIMIT 30`)
 if err!=nil{return out,err};defer rows.Close()
 for rows.Next(){var n researchNotice;var kind string;if err=rows.Scan(&n.ID,&n.Signal,&kind,&n.Shown);err!=nil{return out,err};n.Question=observationQuestions[kind];if n.Question!=""{out.Items=append(out.Items,n)}}
 return out,rows.Err()
}

// A claim is reserved atomically before returning a notice. Multiple clients
// share the same delivery ledger. A lost response still consumes the slot.
func(r *researchService) claimResearchNotice(ctx context.Context,now int64)(*researchNotice,error){
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||r.protection!=""{return nil,nil}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return nil,err};defer tx.Rollback()
 var limit,count int
 var last int64
 if err=tx.QueryRowContext(ctx,`SELECT (SELECT daily_limit FROM research_notification_settings WHERE id=1),
 (SELECT COUNT(*) FROM research_notification_delivery WHERE shown_at>?),
 (SELECT COALESCE(MAX(shown_at),0) FROM research_notification_delivery)`,now-86400).Scan(&limit,&count,&last);err!=nil{return nil,err}
 if limit==0||count>=limit||(last!=0&&now-last<14400){return nil,nil}
 var n researchNotice;var kind string
 err=tx.QueryRowContext(ctx,`SELECT o.id,p.signal,o.kind FROM research_observations o
 JOIN research_objectives p ON p.id=o.objective_id
 WHERE o.state='pending' AND p.state='waiting_user'
 AND o.objective_id=(SELECT objective_id FROM research_selection WHERE id=1)
 AND NOT EXISTS(SELECT 1 FROM research_notification_delivery d WHERE d.observation_id=o.id)
 ORDER BY p.priority DESC,o.id LIMIT 1`).Scan(&n.ID,&n.Signal,&kind)
 if errors.Is(err,sql.ErrNoRows){return nil,nil};if err!=nil{return nil,err}
 n.Question=observationQuestions[kind];if n.Question==""{return nil,nil}
 if _,err=tx.ExecContext(ctx,"INSERT INTO research_notification_delivery VALUES(?,?)",n.ID,now);err!=nil{return nil,err}
 if err=tx.Commit();err!=nil{return nil,err};n.Shown=true;return &n,nil
}

func(r *researchService) handleResearchNotifications(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 ctx,cancel:=context.WithTimeout(req.Context(),2*time.Second);defer cancel()
 if req.Method==http.MethodGet{
 inbox,err:=r.notificationInbox(ctx);if err!=nil{writeJSON(w,503,map[string]string{"error":"Inbox unavailable"});return}
 writeJSON(w,200,inbox);return
 }
 if req.Method!=http.MethodPost||req.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(req.Header.Get("Content-Type"),"application/json"){writeJSON(w,403,map[string]string{"error":"Invalid notification request"});return}
 var input struct{Limit *int `json:"limit"`;Claim bool `json:"claim"`}
 d:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));d.DisallowUnknownFields()
 if d.Decode(&input)!=nil||d.Decode(new(any))!=io.EOF||(input.Limit==nil)==(!input.Claim){writeJSON(w,400,map[string]string{"error":"Provide exactly one notification action"});return}
 if input.Limit!=nil{
 if *input.Limit<0||*input.Limit>2{writeJSON(w,400,map[string]string{"error":"Choose 0, 1 or 2 pop-ups per day"});return}
 if _,err:=r.db.ExecContext(ctx,"UPDATE research_notification_settings SET daily_limit=? WHERE id=1",*input.Limit);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save notification preference"});return}
 writeJSON(w,200,map[string]any{"limit":*input.Limit});return
 }
 // No trusted stationary-speed signal exists yet. Restrict proactive notices
 // to explicit off-vehicle use; even a stopped capture cannot prove parked.
 // This first version deliberately requires the user to be in Research Centre
 // and manually open a stationary review session (client-side). No claim is
 // allowed when physical CAN reception is active or core health is unknown.
 h,why:=probeResearchCore(ctx,false)
 if why!=""||h.Active{writeJSON(w,200,map[string]any{"notice":nil});return}
 notice,err:=r.claimResearchNotice(ctx,time.Now().Unix())
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Notification unavailable"});return}
 writeJSON(w,200,map[string]any{"notice":notice})
}

func proxyResearchNotifications(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if req.Method!=http.MethodGet&&req.Method!=http.MethodPost{writeJSON(w,405,map[string]string{"error":"Method not allowed"});return}
 select{case researchProxySlots<-struct{}{}:defer func(){<-researchProxySlots}();default:writeJSON(w,503,map[string]string{"error":"Research busy"});return}
 upstream,err:=http.NewRequestWithContext(req.Context(),req.Method,"http://localhost/internal/notifications",http.MaxBytesReader(w,req.Body,1024))
 if err!=nil{writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 upstream.Header.Set("Content-Type",req.Header.Get("Content-Type"));upstream.Header.Set("X-Research-Control",req.Header.Get("X-Research-Control"))
 res,err:=researchProxyClient.Do(upstream);if err!=nil{writeJSON(w,503,map[string]string{"error":"Research unavailable"});return};defer res.Body.Close()
 b,err:=io.ReadAll(io.LimitReader(res.Body,32769));if err!=nil||len(b)>32768{writeJSON(w,503,map[string]string{"error":"Inbox unavailable"});return}
 w.Header().Set("Content-Type","application/json");w.WriteHeader(res.StatusCode);_,_=w.Write(b)
}
