package main
import (
 "database/sql"
 "encoding/json"
 "fmt"
 "math"
 "net/http"
 "strconv"
 "strings"
 "time"
)
const ( activityModeControl = "control"; activityModeGrid = "grid" )
type gridStat struct { CANID int64 `json:"can_id"`; CANIDHex string `json:"can_id_hex"`; Extended bool `json:"extended"`; Frames int64 `json:"frames"`; FirstSeen string `json:"first_seen"`; LastSeen string `json:"last_seen"`; LastFrameID int64 `json:"last_frame_id"`; Regular bool `json:"regular"`; MeanIntervalMS float64 `json:"mean_interval_ms"`; IntervalCV float64 `json:"interval_cv"`; ReactivatedFields int `json:"reactivated_fields"` }
func (a *App) handleActivityPreferences(w http.ResponseWriter,r *http.Request) {
 switch r.Method {
 case http.MethodGet:
  var mode string; err:=a.db.QueryRow("SELECT value FROM app_preferences WHERE preference_key='default_activity_mode'").Scan(&mode)
  if err!=nil && err!=sql.ErrNoRows { writeJSON(w,500,map[string]string{"error":err.Error()});return }; if mode=="" { mode=activityModeControl }; writeJSON(w,200,map[string]any{"default_mode":mode})
 case http.MethodPost:
  var req struct { DefaultMode string `json:"default_mode"` }; if json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&req)!=nil { writeJSON(w,400,map[string]string{"error":"Invalid preference"});return }
  mode:=strings.ToLower(strings.TrimSpace(req.DefaultMode)); if mode!=activityModeControl && mode!=activityModeGrid { writeJSON(w,400,map[string]string{"error":"default_mode must be control or grid"});return }
  _,err:=a.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode',?,?) ON CONFLICT(preference_key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",mode,time.Now().UTC().Format(time.RFC3339Nano)); if err!=nil { writeJSON(w,500,map[string]string{"error":err.Error()});return }; writeJSON(w,200,map[string]any{"ok":true,"default_mode":mode})
 default: w.Header().Set("Allow","GET, POST");writeJSON(w,405,map[string]string{"error":"GET or POST required"})
 }
}
func (a *App) handleActivityGrid(w http.ResponseWriter,r *http.Request) {
 requestStarted:=time.Now()
 if r.Method!=http.MethodGet { w.Header().Set("Allow","GET");writeJSON(w,405,map[string]string{"error":"GET required"});return }
 sid,e:=strconv.ParseInt(r.URL.Query().Get("session_id"),10,64);if e!=nil||sid<=0 { writeJSON(w,400,map[string]string{"error":"Valid session_id required"});return }
 cursor,e:=strconv.ParseInt(r.URL.Query().Get("after_frame_id"),10,64);if e!=nil||cursor<0 { writeJSON(w,400,map[string]string{"error":"Valid after_frame_id required"});return }
 var network,start,end int64;var mode,status,interfaceName string
 e=a.db.QueryRow("SELECT network_id,start_frame_id,COALESCE(end_frame_id,0),analysis_mode,status,interface FROM activity_sessions WHERE id=?",sid).Scan(&network,&start,&end,&mode,&status,&interfaceName)
 if e==sql.ErrNoRows { writeJSON(w,404,map[string]string{"error":"Session not found"});return };if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if mode!=activityModeGrid { writeJSON(w,409,map[string]string{"error":"Session is not in Live CAN grid mode"});return }
 var persistedCursor int64;if err:=a.db.QueryRow("SELECT last_processed_frame_id FROM activity_grid_session_state WHERE session_id=?",sid).Scan(&persistedCursor);err!=nil&&err!=sql.ErrNoRows { writeJSON(w,500,map[string]string{"error":err.Error()});return };if persistedCursor>cursor { cursor=persistedCursor }
 if cursor<start-1 { cursor=start-1 };if status=="active" { if a.capture!=nil { _=a.capture.waitForSavedFramesOnInterface(interfaceName,150*time.Millisecond) };if e=a.db.QueryRow("SELECT COALESCE(MAX(id),0) FROM can_frames").Scan(&end);e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return } }
 if e=convertLegacyGridIDFiltersToFields(a.db,network,sid,start,end);e!=nil { writeJSON(w,500,map[string]string{"error":"Cannot convert legacy whole-ID filters to field monitoring: "+e.Error()});return }
 type gridFieldMonitor struct { canID int64; extended int; startBit,bitLength,lastValue int; lastCheckedFrameID int64; reactivatedAt int64; reactivatedValue int }
 monitors:=map[string][]*gridFieldMonitor{}
 monitorRows,monitorErr:=a.db.Query("SELECT can_id,is_extended,start_bit,bit_length,last_value,last_checked_frame_id FROM activity_grid_field_filters WHERE session_id=? AND status='hidden'",sid)
 if monitorErr!=nil { writeJSON(w,500,map[string]string{"error":monitorErr.Error()});return }
 for monitorRows.Next() { m:=&gridFieldMonitor{};if monitorErr=monitorRows.Scan(&m.canID,&m.extended,&m.startBit,&m.bitLength,&m.lastValue,&m.lastCheckedFrameID);monitorErr!=nil { _=monitorRows.Close();writeJSON(w,500,map[string]string{"error":monitorErr.Error()});return };key:=fmt.Sprintf("%d:%d",m.canID,m.extended);monitors[key]=append(monitors[key],m) }
 monitorErr=monitorRows.Err();_=monitorRows.Close();if monitorErr!=nil { writeJSON(w,500,map[string]string{"error":monitorErr.Error()});return }
 rows,e:=a.db.Query("SELECT f.id,f.can_id,f.is_extended,f.timestamp,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id WHERE c.network_id=? AND f.id>? AND f.id<=? AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id",network,cursor,end)
 if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return }
 type batchStat struct { count int64; first,last string; lastID int64; times []time.Time }
 type fieldReactivation struct { canID int64; extended,startBit,bitLength,value int; frameID int64 }
 reactivated:=map[string]fieldReactivation{}
 batch:=map[string]*batchStat{};processed:=int64(0);for rows.Next() { processed++; var id,cid int64;var ext,dlc int;var ts string;var data []byte;if e=rows.Scan(&id,&cid,&ext,&ts,&dlc,&data);e!=nil { _=rows.Close();writeJSON(w,500,map[string]string{"error":e.Error()});return };k:=fmt.Sprintf("%d:%d",cid,ext);b:=batch[k];if b==nil { b=&batchStat{first:ts};batch[k]=b };b.count++;b.last=ts;b.lastID=id;if t,err:=time.Parse(time.RFC3339Nano,ts);err==nil { b.times=append(b.times,t) }
  for _,m:=range monitors[k] { if m.reactivatedAt!=0||id<=m.lastCheckedFrameID { continue };if value,ok:=activityGridFieldValue(data,dlc,m.startBit,m.bitLength);ok&&value!=m.lastValue { m.reactivatedAt=id;m.reactivatedValue=value;filterKey:=fmt.Sprintf("%d:%d:%d:%d",cid,ext,m.startBit,m.bitLength);reactivated[filterKey]=fieldReactivation{canID:cid,extended:ext,startBit:m.startBit,bitLength:m.bitLength,value:value,frameID:id} } }
 }
 if e=rows.Err();e!=nil { _=rows.Close();writeJSON(w,500,map[string]string{"error":e.Error()});return };_ = rows.Close()
 tx,e:=a.db.Begin();if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };defer tx.Rollback()
 for k,b:=range batch { var cid int64;var ext int;_,_=fmt.Sscanf(k,"%d:%d",&cid,&ext);var count,ic,lastID int64;var first,last string;var mean,m2 float64
  e=tx.QueryRow("SELECT frame_count,first_seen,last_seen,interval_count,mean_interval_ms,m2,last_frame_id FROM activity_grid_message_stats WHERE session_id=? AND can_id=? AND is_extended=?",sid,cid,ext).Scan(&count,&first,&last,&ic,&mean,&m2,&lastID)
  if e==sql.ErrNoRows { e=nil;count=0;ic=0;mean=0;m2=0;first=b.first;lastID=0 } else if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if b.lastID<=lastID { continue }
  if count>0 && len(b.times)>0 { if prev,err:=time.Parse(time.RFC3339Nano,last);err==nil { d:=float64(b.times[0].Sub(prev))/float64(time.Millisecond);if d>=0 { ic++;delta:=d-mean;mean+=delta/float64(ic);m2+=delta*(d-mean) } } }
  for i:=1;i<len(b.times);i++ { d:=float64(b.times[i].Sub(b.times[i-1]))/float64(time.Millisecond);if d<0 { continue };ic++;delta:=d-mean;mean+=delta/float64(ic);m2+=delta*(d-mean) }
  count+=b.count;last=b.last
  _,e=tx.Exec("INSERT INTO activity_grid_message_stats(session_id,can_id,is_extended,frame_count,first_seen,last_seen,interval_count,mean_interval_ms,m2,last_frame_id) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(session_id,can_id,is_extended) DO UPDATE SET frame_count=excluded.frame_count,last_seen=excluded.last_seen,interval_count=excluded.interval_count,mean_interval_ms=excluded.mean_interval_ms,m2=excluded.m2,last_frame_id=excluded.last_frame_id",sid,cid,ext,count,first,last,ic,mean,m2,b.lastID);if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return }
 }
 now:=time.Now().UTC().Format(time.RFC3339Nano)
 for _,change:=range reactivated { _,e=tx.Exec("UPDATE activity_grid_field_filters SET status='reactivated',reactivated_at_frame_id=?,reactivated_value=?,updated_at=? WHERE session_id=? AND can_id=? AND is_extended=? AND start_bit=? AND bit_length=? AND status='hidden'",change.frameID,change.value,now,sid,change.canID,change.extended,change.startBit,change.bitLength);if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return } }
 _,e=tx.Exec("INSERT INTO activity_grid_session_state(session_id,clear_through_frame_id,last_processed_frame_id) VALUES(?,0,?) ON CONFLICT(session_id) DO UPDATE SET last_processed_frame_id=MAX(activity_grid_session_state.last_processed_frame_id,excluded.last_processed_frame_id)",sid,end);if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return }
 if e=tx.Commit();e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return }
 stats,e:=a.db.Query("SELECT s.can_id,s.is_extended,s.frame_count,s.first_seen,s.last_seen,s.interval_count,s.mean_interval_ms,s.m2,s.last_frame_id,CASE WHEN f.reason='field_migrated' THEN -1 ELSE COALESCE(f.through_frame_id,-1) END,COALESCE(g.clear_through_frame_id,0),(SELECT COUNT(*) FROM activity_grid_field_filters q WHERE q.session_id=s.session_id AND q.can_id=s.can_id AND q.is_extended=s.is_extended AND q.status='reactivated') FROM activity_grid_message_stats s LEFT JOIN activity_grid_filters f ON f.session_id=s.session_id AND f.can_id=s.can_id AND f.is_extended=s.is_extended LEFT JOIN activity_grid_session_state g ON g.session_id=s.session_id WHERE s.session_id=? ORDER BY s.first_seen ASC,s.can_id ASC,s.is_extended ASC",sid)
 if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };messages:=[]gridStat{};latestFrameAgeMS:=int64(-1)
 for stats.Next() { var x gridStat;var ext int;var ic,through,clearThrough int64;var m2 float64;if e=stats.Scan(&x.CANID,&ext,&x.Frames,&x.FirstSeen,&x.LastSeen,&ic,&x.MeanIntervalMS,&m2,&x.LastFrameID,&through,&clearThrough,&x.ReactivatedFields);e!=nil { _=stats.Close();writeJSON(w,500,map[string]string{"error":e.Error()});return };x.Extended=ext!=0;x.CANIDHex=fmt.Sprintf("0x%X",x.CANID);if stamp,err:=time.Parse(time.RFC3339Nano,x.LastSeen);err==nil { age:=time.Since(stamp).Milliseconds();if age<0 { age=0 };if latestFrameAgeMS<0||age<latestFrameAgeMS { latestFrameAgeMS=age } };if ic>=7&&x.MeanIntervalMS>0 { x.IntervalCV=math.Sqrt(math.Max(0,m2/float64(ic)))/x.MeanIntervalMS;spanMS:=float64(0);firstSeen,firstErr:=time.Parse(time.RFC3339Nano,x.FirstSeen);lastSeen,lastErr:=time.Parse(time.RFC3339Nano,x.LastSeen);if firstErr==nil&&lastErr==nil { spanMS=float64(lastSeen.Sub(firstSeen))/float64(time.Millisecond) };x.Regular=x.Frames>=8&&spanMS>=3000&&x.IntervalCV<=0.15 };if (x.LastFrameID>through && x.LastFrameID>clearThrough) || x.ReactivatedFields>0 { messages=append(messages,x) } }
 e=stats.Err();_ = stats.Close();if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };writeJSON(w,200,map[string]any{"session_id":sid,"mode":mode,"messages":messages,"next_frame_id":end,"processed_frames":processed,"server_time":time.Now().UTC().Format(time.RFC3339Nano),"api_processing_ms":time.Since(requestStarted).Milliseconds(),"latest_frame_age_ms":latestFrameAgeMS,"incremental":true})
}
type gridInternalResponseWriter struct { header http.Header; status int; body strings.Builder }
func (w *gridInternalResponseWriter) Header() http.Header { if w.header==nil { w.header=make(http.Header) }; return w.header }
func (w *gridInternalResponseWriter) WriteHeader(status int) { w.status=status }
func (w *gridInternalResponseWriter) Write(p []byte) (int,error) { if w.status==0 { w.status=http.StatusOK }; return w.body.Write(p) }

func (a *App) handleActivityGridFilter(w http.ResponseWriter,r *http.Request) {
 if r.Method!=http.MethodPost { w.Header().Set("Allow","POST");writeJSON(w,405,map[string]string{"error":"POST required"});return }
 var req struct { SessionID int64 `json:"session_id"`; Action string `json:"action"` };if json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&req)!=nil||req.SessionID<=0 { writeJSON(w,400,map[string]string{"error":"Valid session_id required"});return }
 var mode,status,interfaceName string;var networkID,startFrameID int64;if e:=a.db.QueryRow("SELECT analysis_mode,status,network_id,start_frame_id,interface FROM activity_sessions WHERE id=?",req.SessionID).Scan(&mode,&status,&networkID,&startFrameID,&interfaceName);e!=nil { writeJSON(w,404,map[string]string{"error":"Session not found"});return };if mode!=activityModeGrid||(status!="active"&&req.Action!="restore") { writeJSON(w,409,map[string]string{"error":"This grid filter action requires an active Live CAN grid session"});return }
 if req.Action=="restore" { tx,e:=a.db.Begin();if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };defer tx.Rollback();if _,e=tx.Exec("DELETE FROM activity_grid_filters WHERE session_id=?",req.SessionID);e==nil { _,e=tx.Exec("UPDATE activity_grid_field_filters SET status='unhidden',updated_at=? WHERE session_id=?",time.Now().UTC().Format(time.RFC3339Nano),req.SessionID) };if e==nil { _,e=tx.Exec("INSERT INTO activity_grid_session_state(session_id,clear_through_frame_id) VALUES(?,0) ON CONFLICT(session_id) DO UPDATE SET clear_through_frame_id=0",req.SessionID) };if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if e=tx.Commit();e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };writeJSON(w,200,map[string]any{"ok":true,"restored":true});return }
 if req.Action!="hide_regular"&&req.Action!="clear_to_now" { writeJSON(w,400,map[string]string{"error":"action must be hide_regular, clear_to_now or restore"});return }
 // Bring the incremental grid statistics fully up to date before taking the
 // filter boundary. The nested grid request uses the persisted cursor and
 // processes every saved frame through its own exact high-water mark.
 if a.capture!=nil { if e:=a.capture.waitForSavedFramesOnInterface(interfaceName,3*time.Second);e!=nil { writeJSON(w,503,map[string]string{"error":e.Error()});return } }
 internalRequest, requestErr := http.NewRequest(http.MethodGet, fmt.Sprintf("/api/activity-sessions/grid?session_id=%d&after_frame_id=0", req.SessionID), nil)
 if requestErr != nil { writeJSON(w,500,map[string]string{"error":requestErr.Error()});return }
 internalResponse := &gridInternalResponseWriter{}
 a.handleActivityGrid(internalResponse, internalRequest)
 if internalResponse.status < http.StatusOK || internalResponse.status >= http.StatusMultipleChoices {
  status := internalResponse.status
  if status == 0 { status = http.StatusInternalServerError }
  writeJSON(w,status,map[string]string{"error":"Could not update grid statistics before filtering: "+internalResponse.body.String()})
  return
 }
 var boundary int64
 if e:=a.db.QueryRow("SELECT last_processed_frame_id FROM activity_grid_session_state WHERE session_id=?",req.SessionID).Scan(&boundary);e!=nil {
  writeJSON(w,500,map[string]string{"error":"Could not establish processed frame boundary: "+e.Error()});return
 }
 tx,e:=a.db.Begin();if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };defer tx.Rollback();now:=time.Now().UTC().Format(time.RFC3339Nano);hiddenCount:=0
 if req.Action=="clear_to_now" { _,e=tx.Exec("INSERT INTO activity_grid_session_state(session_id,clear_through_frame_id) VALUES(?,?) ON CONFLICT(session_id) DO UPDATE SET clear_through_frame_id=excluded.clear_through_frame_id",req.SessionID,boundary);if e==nil { e=resetReactivatedGridFields(tx,networkID,req.SessionID,boundary,now) } } else {
  rs,err:=tx.Query("SELECT can_id,is_extended,frame_count,first_seen,last_seen,interval_count,mean_interval_ms,m2 FROM activity_grid_message_stats WHERE session_id=?",req.SessionID);if err!=nil { writeJSON(w,500,map[string]string{"error":err.Error()});return }
  type regularCandidate struct { canID int64; extended int };eligible:=[]regularCandidate{}
  for rs.Next() { var cid,count,ic int64;var ext int;var first,last string;var mean,m2 float64;if err=rs.Scan(&cid,&ext,&count,&first,&last,&ic,&mean,&m2);err!=nil { _=rs.Close();writeJSON(w,500,map[string]string{"error":err.Error()});return };firstSeen,firstErr:=time.Parse(time.RFC3339Nano,first);lastSeen,lastErr:=time.Parse(time.RFC3339Nano,last);spanMS:=float64(0);if firstErr==nil&&lastErr==nil { spanMS=float64(lastSeen.Sub(firstSeen))/float64(time.Millisecond) };if count>=8&&ic>=7&&spanMS>=3000&&mean>0&&math.Sqrt(math.Max(0,m2/float64(ic)))/mean<=0.15 { eligible=append(eligible,regularCandidate{canID:cid,extended:ext}) } }
  if err=rs.Err();err!=nil { _=rs.Close();writeJSON(w,500,map[string]string{"error":err.Error()});return };_=rs.Close()
  for _,candidate:=range eligible { count,err:=addStableGridFieldFilters(tx,networkID,req.SessionID,candidate.canID,candidate.extended,startFrameID,boundary,now);if err!=nil { writeJSON(w,500,map[string]string{"error":"Cannot hide stable fields for "+fmt.Sprintf("0x%X",candidate.canID)+": "+err.Error()});return };if count==0 { _,err=tx.Exec("DELETE FROM activity_grid_filters WHERE session_id=? AND can_id=? AND is_extended=? AND reason='regular'",req.SessionID,candidate.canID,candidate.extended) } else { _,err=tx.Exec("UPDATE activity_grid_filters SET reason='field_migrated',created_at=? WHERE session_id=? AND can_id=? AND is_extended=? AND reason='regular'",now,req.SessionID,candidate.canID,candidate.extended) };if err!=nil { writeJSON(w,500,map[string]string{"error":err.Error()});return };hiddenCount+=count }
 }
 if e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if e=tx.Commit();e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };writeJSON(w,200,map[string]any{"ok":true,"action":req.Action,"boundary_frame_id":boundary,"hidden_count":hiddenCount,"raw_frames_retained":true})
}