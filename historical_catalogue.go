package main

// Offline historical catalogue converter. Build with signal_catalogue.go
// through the normal application package; never start the receiver.
import (
 "context"
 "database/sql"
 "encoding/json"
 "fmt"
 "io"
 "net/http"
 "os"
 "os/signal"
 "path/filepath"
 "sort"
 "syscall"
 "time"
)

const historicalVersion = "0.5.0-beta.1"
type historicalEntry struct {
 Profile catalogueProfile `json:"profile"`
 Last [8]byte `json:"last"`
 LastNS int64 `json:"last_ns"`
 Session int64 `json:"session"`
 Epoch uint64 `json:"epoch"`
 HighStart [64]int64 `json:"high_start"`
}
type historicalCheckpoint struct {
 Version string `json:"version"`
 SourceDevice uint64 `json:"source_device"`
 SourceInode uint64 `json:"source_inode"`
 Boundary int64 `json:"boundary"`
 Watermark int64 `json:"watermark"`
 Scanned uint64 `json:"scanned"`
 Accepted uint64 `json:"accepted"`
 Skipped uint64 `json:"skipped"`
 Uncatalogued uint64 `json:"uncatalogued"`
 Complete bool `json:"complete"`
 ElapsedMS int64 `json:"elapsed_ms"`
 Epoch uint64 `json:"epoch"`
 Entries []historicalEntry `json:"entries"`
}
func historicalWrite(path string, value any) error {
 f,e:=os.CreateTemp(filepath.Dir(path),".historical-");if e!=nil{return e};defer os.Remove(f.Name());defer f.Close()
 enc:=json.NewEncoder(f);if e=enc.Encode(value);e!=nil{return e}
 if e=f.Sync();e!=nil{return e};if e=f.Close();e!=nil{return e}
 if e=os.Rename(f.Name(),path);e!=nil{return e}
 dir,e:=os.Open(filepath.Dir(path));if e!=nil{return e};defer dir.Close();return dir.Sync()
}
func historicalGuard(ctx context.Context) error {
 // Never process while either physical adapter is present, even if idle.
 for _,bus:=range []string{"can0","can1"} {
  if _,e:=os.Stat("/sys/class/net/"+bus);!os.IsNotExist(e){return fmt.Errorf("physical CAN interface present or unavailable to check: %s",bus)}
 }
 q,cancel:=context.WithTimeout(ctx, time.Second);defer cancel()
 req,e:=http.NewRequestWithContext(q,http.MethodGet,"http://127.0.0.1:8090/api/research/core-health",nil);if e!=nil{return e}
 resp,e:=http.DefaultClient.Do(req);if e!=nil{return e};defer resp.Body.Close()
 var h struct { Active *bool `json:"active"`; ReceiverError *bool `json:"receiver_error"`; Backlog *int `json:"backlog"` }
 if resp.StatusCode!=200||json.NewDecoder(io.LimitReader(resp.Body,4096)).Decode(&h)!=nil||h.Active==nil||h.ReceiverError==nil||h.Backlog==nil||*h.Active||*h.ReceiverError||*h.Backlog>=128{return fmt.Errorf("core health gate rejected")}
 return nil
}
func runHistoricalCatalogue(source,output string) error {
 ctx,stop:=signal.NotifyContext(context.Background(),syscall.SIGINT,syscall.SIGTERM);defer stop()
 if e:=historicalGuard(ctx);e!=nil{return e}
 st,e:=os.Stat(source);if e!=nil{return e}
 identity,ok:=st.Sys().(*syscall.Stat_t);if !ok{return fmt.Errorf("source identity unavailable")}
 if e=os.MkdirAll(output,0700);e!=nil{return e}
 lock,e:=os.OpenFile(filepath.Join(output,"converter.lock"),os.O_CREATE|os.O_RDWR,0600);if e!=nil{return e};defer lock.Close()
 if e=syscall.Flock(int(lock.Fd()),syscall.LOCK_EX|syscall.LOCK_NB);e!=nil{return fmt.Errorf("converter already running: %w",e)}
 db,e:=sql.Open("sqlite3",source+"?mode=ro&_query_only=1&_busy_timeout=500");if e!=nil{return e};defer db.Close();db.SetMaxOpenConns(1)
 checkpoint:=filepath.Join(output,"checkpoint.json")
 h:=historicalCheckpoint{Version:historicalVersion,SourceDevice:uint64(identity.Dev),SourceInode:identity.Ino}
 if raw,e:=os.ReadFile(checkpoint);e==nil {
  if e=json.Unmarshal(raw,&h);e!=nil{return e}
  if h.Version!=historicalVersion||h.SourceDevice!=uint64(identity.Dev)||h.SourceInode!=identity.Ino||h.Watermark<0||h.Watermark>h.Boundary||len(h.Entries)>catalogueMaxProfiles||h.Scanned!=h.Accepted+h.Skipped+h.Uncatalogued{return fmt.Errorf("checkpoint incompatible; preserve and inspect")}
 } else if os.IsNotExist(e) {
  if e=db.QueryRowContext(ctx,"SELECT COALESCE(MAX(id),0) FROM can_frames").Scan(&h.Boundary);e!=nil{return e}
  if e=historicalWrite(checkpoint,&h);e!=nil{return e}
 } else {return e}
 profiles:=make(map[catalogueKey]*catalogueProfile,len(h.Entries))
 for _,entry:=range h.Entries {
  p:=entry.Profile
  if catalogueBus(p.Key.Bus)<0||p.Key.DLC<0||p.Key.DLC>8{return fmt.Errorf("invalid checkpoint profile")}
  if profiles[p.Key]!=nil{return fmt.Errorf("duplicate checkpoint profile")}
  p.last=entry.Last;p.lastNS=entry.LastNS;p.session=entry.Session;p.epoch=entry.Epoch;p.highStart=entry.HighStart;profiles[p.Key]=&p
 }
 start:=time.Now();prior:=h.ElapsedMS
 save:=func()error{
  h.ElapsedMS=prior+time.Since(start).Milliseconds()
  h.Entries=make([]historicalEntry,0,len(profiles))
  for _,p:=range profiles{h.Entries=append(h.Entries,historicalEntry{*p,p.last,p.lastNS,p.session,p.epoch,p.highStart})}
  sort.Slice(h.Entries,func(i,j int)bool{a,b:=h.Entries[i].Profile.Key,h.Entries[j].Profile.Key;if a.Bus!=b.Bus{return a.Bus<b.Bus};if a.ID!=b.ID{return a.ID<b.ID};if a.Extended!=b.Extended{return !a.Extended};return a.DLC<b.DLC})
  return historicalWrite(checkpoint,&h)
 }
 progress:=func(){
  pct:=100.0;if h.Boundary>0{pct=100*float64(h.Watermark)/float64(h.Boundary)}
  elapsed:=time.Duration(prior+time.Since(start).Milliseconds())*time.Millisecond
  eta:="unknown";if h.Watermark>0{eta=(time.Duration(float64(elapsed)*float64(h.Boundary-h.Watermark)/float64(h.Watermark))).Round(time.Second).String()}
  fmt.Printf("Progress: %.2f%% | Rows scanned: %d | Elapsed: %s | ETA: %s | Profiles: %d\n",pct,h.Scanned,elapsed.Round(time.Second),eta,len(profiles))
 }
 lastSave:=time.Now()
 for !h.Complete {
  if ctx.Err()!=nil{return save()}
  if e=historicalGuard(ctx);e!=nil{if se:=save();se!=nil{return se};return e}
  rows,e:=db.QueryContext(ctx,`SELECT id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data FROM can_frames NOT INDEXED WHERE id>? AND id<=? ORDER BY id LIMIT 4096`,h.Watermark,h.Boundary)
  if e!=nil{return e}
  n:=0
  for rows.Next(){
   var id,canID int64;var session sql.NullInt64;var stamp,bus string;var extended,remote,frameError,dlc int;var data []byte
   if e=rows.Scan(&id,&session,&stamp,&bus,&canID,&extended,&remote,&frameError,&dlc,&data);e!=nil{rows.Close();return e}
   n++;h.Scanned++;h.Watermark=id
   t,te:=time.Parse(time.RFC3339Nano,stamp)
   if !session.Valid||session.Int64<=0||catalogueBus(bus)<0||remote!=0||frameError!=0||dlc<0||dlc>8||len(data)!=dlc||canID<0||canID>0x1fffffff||(extended!=0&&extended!=1)||(extended==0&&canID>0x7ff)||te!=nil||t.UnixNano()<=0{h.Skipped++;h.Epoch++;continue}
   k:=catalogueKey{bus,uint32(canID),extended==1,dlc}
   p:=profiles[k];if p==nil{if len(profiles)>=catalogueMaxProfiles{h.Uncatalogued++;continue};p=&catalogueProfile{Key:k};profiles[k]=p}
   f:=catalogueFrame{key:k,timestamp:t.UnixNano(),session:session.Int64};copy(f.data[:],data);p.observe(f,h.Epoch);h.Accepted++
  }
  e=rows.Err();rows.Close();if e!=nil{return e}
  if n==0{h.Watermark=h.Boundary;h.Complete=true}
  if h.Watermark==h.Boundary{h.Complete=true}
  if h.Complete||time.Since(lastSave)>=15*time.Second{if e=save();e!=nil{return e};progress();lastSave=time.Now()}
  if !h.Complete{select{case <-ctx.Done():return save();case <-time.After(20*time.Millisecond):}}
 }
 // Full historical aggregate export; deliberately do not merge overlapping live observations.
 summaries:=make([]catalogueSummary,0,len(h.Entries))
 for _,entry:=range h.Entries{p:=entry.Profile;summaries=append(summaries,p.summary())}
 export:=map[string]any{"version":historicalVersion,"schema":1,"vehicle":"2014 UK Ford Transit V363 Euro 5, 2.2 TDCi, manual","coverage":"Historical stored physical CAN data only; no live merge; progress based on frame ID range, not exact row count. Aggregate patterns are not validated signal identities.","frame_id_boundary":h.Boundary,"rows_scanned":h.Scanned,"observations":h.Accepted,"skipped":h.Skipped,"uncatalogued":h.Uncatalogued,"complete":true,"profiles":summaries}
 if e=historicalWrite(filepath.Join(output,"historical-catalogue.json"),export);e!=nil{return e}
 fmt.Println("Complete:",filepath.Join(output,"historical-catalogue.json"))
 return nil
}
