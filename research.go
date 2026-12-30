package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "io"
 "log"
 "net/http"
 "os"
 "strings"
 "sync"
 "time"
)

// Research has its own database. Capture writes and schema are unchanged.
type researchService struct {
 db *sql.DB
 source *sql.DB
 mu sync.Mutex
 cancel context.CancelFunc
 enabled bool
 state string
}

type researchStatus struct {
 Enabled bool `json:"enabled"`
 State string `json:"state"`
 Watermark int64 `json:"watermark"`
 Batches int64 `json:"batches"`
 Frames int64 `json:"frames"`
}

func openResearch(path string, source *sql.DB) (*researchService,error) {
 db,err:=sql.Open("sqlite3",path+"?_journal_mode=WAL&_busy_timeout=2000")
 if err!=nil{return nil,err}
 db.SetMaxOpenConns(1)
 r:=&researchService{db:db,source:source,state:"disabled"}
 _,err=db.Exec(`
 CREATE TABLE IF NOT EXISTS research_settings (
 id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0,
 watermark INTEGER NOT NULL DEFAULT 0);
 INSERT OR IGNORE INTO research_settings(id) VALUES(1);
 CREATE TABLE IF NOT EXISTS research_batches (
 id INTEGER PRIMARY KEY, first_frame INTEGER NOT NULL, last_frame INTEGER NOT NULL UNIQUE,
 physical_frames INTEGER NOT NULL, summary TEXT NOT NULL, created_at TEXT NOT NULL);
 `)
 if err==nil{err=initResearchJobs(db)}
 if err==nil{err=initResearchPlanner(db)}
 if err==nil{err=db.QueryRow("SELECT enabled FROM research_settings WHERE id=1").Scan(&r.enabled)}
 if err!=nil{db.Close();return nil,err}
 if r.enabled{r.state="gathering"}
 return r,nil
}

func (r *researchService) setEnabled(ctx context.Context, enabled bool) error {
 r.mu.Lock();defer r.mu.Unlock()
 if _,err:=r.db.ExecContext(ctx,"UPDATE research_settings SET enabled=? WHERE id=1",enabled);err!=nil{return err}
 r.enabled=enabled
 if !enabled {if r.cancel!=nil{r.cancel()};r.state="disabled"} else if r.state=="disabled"{r.state="gathering"}
 return nil
}

func (r *researchService) status(ctx context.Context)(researchStatus,error){
 r.mu.Lock();defer r.mu.Unlock()
 s:=researchStatus{Enabled:r.enabled,State:r.state}
 err:=r.db.QueryRowContext(ctx,`SELECT watermark,(SELECT COUNT(*) FROM research_batches),(SELECT COALESCE(SUM(physical_frames),0) FROM research_batches) FROM research_settings WHERE id=1`).Scan(&s.Watermark,&s.Batches,&s.Frames)
 return s,err
}

type researchProfile struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 Frames int `json:"frames"`
 ChangedMask []int `json:"changed_mask"`
 first []byte
}

func (r *researchService) analyseBatch(parent context.Context) error {
 r.mu.Lock()
 if !r.enabled {r.mu.Unlock();return nil}
 ctx,cancel:=context.WithTimeout(parent,3*time.Second)
 r.cancel=cancel
 r.mu.Unlock()
 defer func(){cancel();r.mu.Lock();r.cancel=nil;r.mu.Unlock()}()
 var watermark int64
 if err:=r.db.QueryRowContext(ctx,"SELECT watermark FROM research_settings WHERE id=1").Scan(&watermark);err!=nil{return err}
 rows,err:=r.source.QueryContext(ctx,`SELECT id,interface,can_id,is_extended,dlc,data,is_remote,is_error FROM can_frames WHERE id>? ORDER BY id LIMIT 2048`,watermark)
 if err!=nil{return err}
 defer rows.Close()
 profiles:=map[struct{bus string;id int64;ext bool;dlc int}]*researchProfile{}
 var first,last int64
 count:=0
 for rows.Next(){
 var id,cid int64
 var bus string
 var ext,remote,bad bool
 var dlc int
 var data []byte
 if err:=rows.Scan(&id,&bus,&cid,&ext,&dlc,&data,&remote,&bad);err!=nil{return err}
 if first==0{first=id};last=id
 if (bus!="can0"&&bus!="can1")||remote||bad||dlc<0||dlc>8||len(data)<dlc{continue}
 key:=struct{bus string;id int64;ext bool;dlc int}{bus,cid,ext,dlc}
 p:=profiles[key]
 if p==nil{p=&researchProfile{Interface:bus,CANID:cid,Extended:ext,DLC:dlc,ChangedMask:make([]int,dlc),first:append([]byte(nil),data[:dlc]...)};profiles[key]=p}
 p.Frames++;count++
 for i:=0;i<dlc;i++{p.ChangedMask[i]|=int(p.first[i]^data[i])}
 }
 if err:=rows.Err();err!=nil{return err}
 rows.Close()
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||ctx.Err()!=nil{return ctx.Err()}
 if last==0{r.state="gathering";return nil}
 summary:=make([]*researchProfile,0,len(profiles))
 for _,p:=range profiles{summary=append(summary,p)}
 data,err:=json.Marshal(summary);if err!=nil{return err}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 if count>0{if _,err=tx.ExecContext(ctx,"INSERT INTO research_batches(first_frame,last_frame,physical_frames,summary,created_at) VALUES(?,?,?,?,?)",first,last,count,string(data),time.Now().UTC().Format(time.RFC3339));err!=nil{return err}}
 if _,err=tx.ExecContext(ctx,"UPDATE research_settings SET watermark=? WHERE id=1",last);err!=nil{return err}
 if err=tx.Commit();err!=nil{return err}
 r.state="gathering"
 return nil
}

func (r *researchService) run(ctx context.Context){
 ticker:=time.NewTicker(30*time.Second);defer ticker.Stop()
 for {
 if err:=r.analyseBatch(ctx);err!=nil&&!errors.Is(err,context.Canceled){
 r.mu.Lock();if r.enabled{r.state="worker_error"};r.mu.Unlock()
 log.Printf("Research batch: %v",err)
 }
 if image:=os.Getenv("CAN_RESEARCH_IMAGE");image!=""&&ctx.Err()==nil{if err:=r.runScriptJob(ctx,researchSandbox{image:image});err!=nil{log.Printf("Research job: %v",err)}}
 if ctx.Err()==nil{if err:=r.planNext(ctx);err!=nil{log.Printf("Research planner: %v",err)}}
 select{case <-ctx.Done():return;case <-ticker.C:}
 }
}

func (r *researchService) handle(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 ctx,cancel:=context.WithTimeout(req.Context(),4*time.Second);defer cancel()
 switch req.Method{
 case http.MethodGet:
 case http.MethodPost:
 // JSON plus a custom header blocks ordinary cross-origin forms. The app
 // still relies on its existing trusted-LAN access boundary.
 if !strings.HasPrefix(req.Header.Get("Content-Type"),"application/json")||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 var input struct{Enabled *bool `json:"enabled"`}
 dec:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));dec.DisallowUnknownFields()
 if dec.Decode(&input)!=nil||input.Enabled==nil||dec.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Expected enabled boolean"});return}
 if err:=r.setEnabled(ctx,*input.Enabled);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save setting"});return}
 default:w.Header().Set("Allow","GET, POST");writeJSON(w,405,map[string]string{"error":"Method not allowed"});return
 }
 status,err:=r.status(ctx);if err!=nil{writeJSON(w,503,map[string]string{"error":"Research status unavailable"});return}
 writeJSON(w,200,status)
}
