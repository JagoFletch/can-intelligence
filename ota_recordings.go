package main

import (
 "database/sql"
 "net/http"
 "os"
 "time"
)

// Keep continuations separate from ordinary interrupted-session recovery.
// The old session retains its actual frame boundary and the new one begins
// only on a matching network after its receiver has started.
func initOTARecordings(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS ota_recording_continuations(
 original_id INTEGER PRIMARY KEY, network_id INTEGER NOT NULL,
 interface TEXT NOT NULL, analysis_mode TEXT NOT NULL,
 created_at TEXT NOT NULL, resumed_id INTEGER
 )`)
 return err
}

func otaInstalling()bool{
 // The marker is maintained by the privileged updater only.
 _,err:=os.Stat(otaStateDir+"/maintenance")
 return err==nil
}

func(a *App) handleOTAPrepareRecordings(w http.ResponseWriter,r *http.Request){
 if !researchAdminLoopback(r)||r.Method!=http.MethodPost||r.Header.Get("X-OTA-Control")!="1"||!otaInstalling(){
  writeJSON(w,403,map[string]string{"error":"Local updater maintenance required"});return
 }
 a.capture.activityMu.Lock();defer a.capture.activityMu.Unlock()
 _,err:=a.db.Exec(`INSERT OR IGNORE INTO ota_recording_continuations(original_id,network_id,interface,analysis_mode,created_at)
 SELECT id,network_id,interface,analysis_mode,? FROM activity_sessions WHERE status='active'`,time.Now().UTC().Format(time.RFC3339Nano))
 if err!=nil{writeJSON(w,500,map[string]string{"error":"Unable to preserve recording state"});return}
 writeJSON(w,200,map[string]bool{"ok":true})
}

func(m *CaptureManager) resumeOTARecording(name string)error{
 if otaInstalling(){return nil}
 m.activityMu.Lock();defer m.activityMu.Unlock()
 s:=m.getStatusForInterface(name)
 if !s.Running||s.CaptureID<=0{return nil}
 tx,err:=m.db.Begin();if err!=nil{return err};defer tx.Rollback()
 var original,network int64
 var mode string
 err=tx.QueryRow(`SELECT q.original_id,q.network_id,q.analysis_mode
 FROM ota_recording_continuations q
 JOIN activity_sessions a ON a.id=q.original_id AND a.status='interrupted'
 JOIN captures c ON c.id=? AND c.network_id=q.network_id
 WHERE q.interface=? AND q.resumed_id IS NULL ORDER BY q.original_id DESC LIMIT 1`,s.CaptureID,name).Scan(&original,&network,&mode)
 if err==sql.ErrNoRows{return nil};if err!=nil{return err}
 var active int
 if err=tx.QueryRow("SELECT COUNT(*) FROM activity_sessions WHERE network_id=? AND status='active'",network).Scan(&active);err!=nil{return err}
 if active!=0{return nil}
 var start int64
 if err=tx.QueryRow("SELECT COALESCE(MAX(id),0)+1 FROM can_frames").Scan(&start);err!=nil{return err}
 res,err:=tx.Exec(`INSERT INTO activity_sessions(network_id,interface,capture_id_started,started_at,start_frame_id,activity_start_frame_id,status,analysis_mode)
 VALUES(?,?,?,?,?,?,'active',?)`,network,name,s.CaptureID,time.Now().UTC().Format(time.RFC3339Nano),start,start,mode)
 if err!=nil{return err};id,err:=res.LastInsertId();if err!=nil{return err}
 if _,err=tx.Exec("UPDATE ota_recording_continuations SET resumed_id=? WHERE original_id=?",id,original);err!=nil{return err}
 if err=tx.Commit();err!=nil{return err}
 m.setRecording(name,true)
 return nil
}
