package main

import (
 "context"
 "crypto/sha256"
 "io"
 "database/sql"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "net/http"
 "strings"
 "sync"
 "syscall"
 "time"
)

type diagnosticCandidate struct {
 ID string `json:"id"`
 Name string `json:"name"`
 Group string `json:"group"`
 Unit string `json:"unit"`
 DID uint16 `json:"did"`
 Bytes int `json:"-"`
 Scale float64 `json:"-"`
 Offset float64 `json:"-"`
}
var diagnosticCandidates = []diagnosticCandidate{
 {"rpm","Engine speed","Engine","rpm",0xF40C,2,.25,0},
 {"load","Calculated engine load","Engine","%",0xF404,1,100.0/255,0},
 {"coolant","Coolant temperature","Engine","°C",0xF405,1,1,-40},
 {"oil","Oil temperature","Engine","°C",0xF45C,1,1,-40},
 {"intake","Intake air temperature","Engine","°C",0xF40F,1,1,-40},
 {"fuel","Fuel level","Fuel and air","%",0xF42F,1,100.0/255,0},
 {"rail","Fuel rail gauge pressure","Fuel and air","kPa",0xF423,2,10,0},
 {"maf","Mass airflow","Fuel and air","g/s",0xF410,2,.01,0},
 {"map","Manifold absolute pressure","Fuel and air","kPa",0xF40B,1,1,0},
 {"baro","Barometric pressure","Fuel and air","kPa",0xF433,1,1,0},
 {"egr","Commanded EGR","Fuel and air","%",0xF42C,1,100.0/255,0},
 {"egt1","Exhaust temperature B1S1 (catalyst PID)","Exhaust","°C",0xF43C,2,.1,-40},
 {"egt2","Exhaust temperature B1S2 (catalyst PID)","Exhaust","°C",0xF43E,2,.1,-40},
 {"speed","Vehicle speed","Vehicle and diagnostics","mph",0xF40D,1,.621371192237334,0},
 {"ambient","Ambient temperature","Vehicle and diagnostics","°C",0xF446,1,1,-40},
 {"voltage","ECU voltage","Vehicle and diagnostics","V",0xF442,2,.001,0},
 {"distance","Distance since DTC clear","Vehicle and diagnostics","mi",0xF431,2,.621371192237334,0},
 {"time","Time since DTC clear","Vehicle and diagnostics","h",0xF44E,2,1.0/60,0},
 {"runtime","Engine runtime since start","Vehicle and diagnostics","s",0xF41F,2,1,0},
}
type diagnosticReading struct {
 Value float64 `json:"value"`
 Raw string `json:"raw"`
 At string `json:"at"`
}
type diagnosticEntry struct {
 diagnosticCandidate
 Reading *diagnosticReading `json:"reading,omitempty"`
 Saved bool `json:"saved"`
 Overview bool `json:"overview"`
}
type diagnosticState struct {
 mu sync.Mutex
 samples map[string]diagnosticReading
 confirmation transmissionConfirmation
}
func initDiagnosticDiscoveries(db *sql.DB) error {
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS confirmed_diagnostic_discoveries (
 candidate_id TEXT PRIMARY KEY, name TEXT NOT NULL, did INTEGER NOT NULL, unit TEXT NOT NULL,
 scale REAL NOT NULL, offset REAL NOT NULL, value REAL NOT NULL, raw TEXT NOT NULL,
 sampled_at TEXT NOT NULL, confirmed_at TEXT NOT NULL, overview INTEGER NOT NULL DEFAULT 0
 )`)
 return err
}
func decodeDiagnosticReading(c diagnosticCandidate,p []byte)(diagnosticReading,error){
 if len(p)>=3 && p[0]==0x7f && p[1]==0x22{return diagnosticReading{},fmt.Errorf("ECU rejected read: NRC 0x%02X",p[2])}
 if len(p)!=3+c.Bytes || p[0]!=0x62 || p[1]!=byte(c.DID>>8)||p[2]!=byte(c.DID){return diagnosticReading{},fmt.Errorf("unexpected response %X",p)}
 var v uint32
 for _,b:=range p[3:]{v=v<<8|uint32(b)}
 return diagnosticReading{Value:float64(v)*c.Scale+c.Offset,Raw:strings.ToUpper(hex.EncodeToString(p)),At:time.Now().UTC().Format(time.RFC3339Nano)},nil
}
// This scope is for a one-use manual test only, not a vehicle-verified approval.
func diagnosticManualScope(c diagnosticCandidate)string{
 return fmt.Sprintf("manual-pcm-read-v1:%s:%04x:can0:500000:parked-engine-off",c.ID,c.DID)
}
func (a *App) readDiagnosticCandidate(ctx context.Context,c diagnosticCandidate,tokens ...string)(reading diagnosticReading,retErr error){
 if !canControlMutex.TryLock(){return reading,fmt.Errorf("CAN interface is busy; try again")}
 defer canControlMutex.Unlock()
 // Only the compiled read catalogue is eligible. Do not accept arbitrary
 // request data or treat a successful response as durable permission.
 eligible:=false
 for _,known:=range diagnosticCandidates{if known==c{eligible=true;break}}
 scope:=diagnosticManualScope(c)
 digest:=fmt.Sprintf("%x",sha256.Sum256([]byte(scope)))
 if !eligible||len(tokens)!=1||!a.diagnostics.confirmation.consume(scope,tokens[0],time.Now()){
  _,_=a.db.ExecContext(ctx,"INSERT INTO transmission_audit(scope_digest,action,reason) VALUES(?,'blocked','Manual diagnostic confirmation missing or invalid')",digest)
  return reading,errors.New("A fresh single-use operator confirmation is required")
 }
 if _,err:=a.db.ExecContext(ctx,"INSERT INTO transmission_audit(scope_digest,action,reason) VALUES(?,'attempt',?)",digest,"Operator-confirmed manual read: "+c.ID);err!=nil{return reading,errors.New("Transmission blocked: audit unavailable")}
 defer func(){
  auditCtx,stop:=context.WithTimeout(context.Background(),2*time.Second);defer stop()
  action,reason:="completed","Manual read returned expected response; not a safety approval"
  if retErr!=nil{action,reason="failed","Manual read did not complete successfully"}
  if _,e:=a.db.ExecContext(auditCtx,"INSERT INTO transmission_audit(scope_digest,action,reason) VALUES(?,?,?)",digest,action,reason);e!=nil{retErr=errors.Join(retErr,errors.New("Transmission audit outcome could not be saved"))}
 }()
 mode,err:=readMileageMode()
 if err!=nil || mode!="VAN"{return reading,fmt.Errorf("Verified VAN mode required")}
 var source captureSource
 found:=false
 for _,s:=range physicalCaptureSources(){if s.interfaceName=="can0" && s.bitrate==500000{source=s;found=true;break}}
 if !found{return reading,fmt.Errorf("HS-CAN unavailable")}
 if err=verifyOdometerInterface(source);err!=nil{return reading,err}
 running:=a.capture.getStatusForInterface("can0").Running
 if !running{return reading,fmt.Errorf("HS-CAN receiver is not running")}
 if err=a.capture.stopAndWaitInterface("can0");err!=nil{return reading,err}
 defer func(){
  mode,err:=readMileageMode()
  if err!=nil||mode!="VAN"{
   _,e:=canCommand("link","set","can0","down")
   retErr=errors.Join(retErr,fmt.Errorf("mode changed"),e);return
  }
  if err=setCANListenOnlyFor("can0",500000,true);err!=nil{retErr=errors.Join(retErr,fmt.Errorf("listen-only restoration: %w",err));return}
  if err=ensureAutomaticCaptureSource(source);err==nil{err=a.capture.startSource(source)}
  if err!=nil{retErr=errors.Join(retErr,fmt.Errorf("receiver restoration: %w",err))}
 }()
 if err=ctx.Err();err!=nil{return reading,err}
 if err=setCANListenOnlyFor("can0",500000,false);err!=nil{return reading,err}
 if err=verifyOdometerInterfaceDuringTest(source);err!=nil{return reading,err}
 fd,err:=openTransitUDSSocket("can0",0x7E0,0x7E8)
 if err!=nil{return reading,err};defer syscall.Close(fd)
 if err=ctx.Err();err!=nil{return reading,err}
 request:=[]byte{0x22,byte(c.DID>>8),byte(c.DID)}
 n,err:=syscall.Write(fd,request)
 if err!=nil||n!=len(request){return reading,fmt.Errorf("diagnostic write failed: %d bytes, %v",n,err)}
 until:=time.Now().Add(1200*time.Millisecond)
 buf:=make([]byte,64)
 for time.Now().Before(until)&&ctx.Err()==nil{
  n,e:=syscall.Read(fd,buf)
  if e==nil{
   if n>=3&&buf[0]==0x7f&&buf[1]==0x22&&buf[2]==0x78{continue}
   return decodeDiagnosticReading(c,buf[:n])
  }
  if !errors.Is(e,syscall.EAGAIN)&&!errors.Is(e,syscall.EWOULDBLOCK)&&!errors.Is(e,syscall.EINTR){return reading,e}
 }
 return reading,fmt.Errorf("No response from PCM")
}
func (a *App) handleDiagnosticDiscoveries(w http.ResponseWriter,r *http.Request){
 fail:=func(status int,err error){writeJSON(w,status,map[string]string{"error":err.Error()})}
 if r.Method==http.MethodGet{
  rows,err:=a.db.QueryContext(r.Context(),`SELECT candidate_id,value,raw,sampled_at,overview FROM confirmed_diagnostic_discoveries`)
  if err!=nil{fail(500,err);return}
  saved:=map[string]diagnosticReading{}; visible:=map[string]bool{}
  for rows.Next(){var id string;var sample diagnosticReading;var show bool;if err=rows.Scan(&id,&sample.Value,&sample.Raw,&sample.At,&show);err!=nil{break};saved[id]=sample;visible[id]=show}
  if err==nil{err=rows.Err()};rows.Close();if err!=nil{fail(500,err);return}
  a.diagnostics.mu.Lock();defer a.diagnostics.mu.Unlock()
  entries:=make([]diagnosticEntry,0,len(diagnosticCandidates))
  for _,c:=range diagnosticCandidates{
   sample,ok:=saved[c.ID];e:=diagnosticEntry{diagnosticCandidate:c,Saved:ok,Overview:visible[c.ID]}
   if latest,yes:=a.diagnostics.samples[c.ID];yes{sample=latest;ok=true}
   if ok{e.Reading=&sample}
   entries=append(entries,e)
  }
  writeJSON(w,200,entries);return
 }
 if r.Method!=http.MethodPost{fail(405,fmt.Errorf("GET or POST required"));return}
 var req struct{ ID string `json:"id"`; Action string `json:"action"`; Overview bool `json:"overview"`; Confirmation string `json:"confirmation"`; Parked bool `json:"parked"` }
 dec:=json.NewDecoder(http.MaxBytesReader(w,r.Body,4096));dec.DisallowUnknownFields()
 if err:=dec.Decode(&req);err!=nil{fail(400,err);return}
 if dec.Decode(new(any))!=io.EOF{fail(400,errors.New("Invalid diagnostic request"));return}
 if req.Action=="test"||req.Action=="prepare_test"{
  if !researchAdminLoopback(r)||r.Header.Get("X-Research-Control")!="1"||!strings.HasPrefix(r.Header.Get("Content-Type"),"application/json"){fail(403,errors.New("Manual tests require the local administrative SSH tunnel"));return}
 }
 var c diagnosticCandidate
 for _,item:=range diagnosticCandidates{if item.ID==req.ID{c=item;break}}
 if c.ID==""{fail(400,fmt.Errorf("Unknown candidate"));return}
 switch req.Action{
 case "prepare_test":
  if req.Confirmation!=""||req.Parked{fail(400,errors.New("Prepare the test before confirming"));return}
  token,err:=a.diagnostics.confirmation.issue(diagnosticManualScope(c),time.Now())
  if err!=nil{fail(503,errors.New("Confirmation unavailable"));return}
  w.Header().Set("Cache-Control","no-store")
  writeJSON(w,200,map[string]any{"confirmation":token,"expires_seconds":45,"description":"One manual read of "+c.Name+"; HS-CAN capture is briefly paused. No permanent approval is granted."});return
 case "test":
  if !req.Parked{fail(409,errors.New("Confirm that the vehicle is safely parked, engine off, ignition on"));return}
  a.diagnostics.mu.Lock();delete(a.diagnostics.samples,c.ID);a.diagnostics.mu.Unlock()
  ctx,cancel:=context.WithTimeout(r.Context(),8*time.Second);defer cancel()
  sample,err:=a.readDiagnosticCandidate(ctx,c,req.Confirmation)
  if err!=nil{fail(409,err);return}
  a.diagnostics.mu.Lock();if a.diagnostics.samples==nil{a.diagnostics.samples=make(map[string]diagnosticReading)};a.diagnostics.samples[c.ID]=sample;a.diagnostics.mu.Unlock()
  // Retesting a saved candidate refreshes its recorded sample, not its confirmation or visibility.
  _,err=a.db.ExecContext(r.Context(),`UPDATE confirmed_diagnostic_discoveries SET value=?,raw=?,sampled_at=? WHERE candidate_id=?`,sample.Value,sample.Raw,sample.At,c.ID)
  if err!=nil{fail(500,err);return};writeJSON(w,200,sample)
 case "confirm":
  a.diagnostics.mu.Lock();sample,ok:=a.diagnostics.samples[c.ID];a.diagnostics.mu.Unlock()
  if !ok{fail(409,fmt.Errorf("Run a successful test before confirming"));return}
  _,err:=a.db.ExecContext(r.Context(),`INSERT INTO confirmed_diagnostic_discoveries(candidate_id,name,did,unit,scale,offset,value,raw,sampled_at,confirmed_at,overview) VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(candidate_id) DO UPDATE SET value=excluded.value,raw=excluded.raw,sampled_at=excluded.sampled_at,overview=excluded.overview`,c.ID,c.Name,c.DID,c.Unit,c.Scale,c.Offset,sample.Value,sample.Raw,sample.At,time.Now().UTC().Format(time.RFC3339Nano),req.Overview)
  if err!=nil{fail(500,err);return};writeJSON(w,200,map[string]bool{"saved":true})
 case "visibility":
  res,err:=a.db.ExecContext(r.Context(),`UPDATE confirmed_diagnostic_discoveries SET overview=? WHERE candidate_id=?`,req.Overview,c.ID)
  if err!=nil{fail(500,err);return};n,_:=res.RowsAffected();if n==0{fail(409,fmt.Errorf("Confirm discovery first"));return};writeJSON(w,200,map[string]bool{"saved":true})
 default:fail(400,fmt.Errorf("Unknown action"))
 }
}
