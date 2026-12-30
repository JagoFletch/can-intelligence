package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "log"
 "math"
 "net/http"
 "time"
)

// One persistent session at a time. Observations are taken from the passive
// live catalogue, never from historical frames or a diagnostic request.
type fuelCalibrationSession struct {
 ID int64 `json:"id"`
 State string `json:"state"`
 StartedAt string `json:"started_at"`
 Baseline *float64 `json:"baseline"`
 BaselineAt string `json:"baseline_at"`
 Candidate *float64 `json:"candidate"`
 CandidateAt string `json:"candidate_at"`
 ConfirmedAt string `json:"confirmed_at"`
 BeforeKM *float64 `json:"before_km"`
 AfterKM *float64 `json:"after_km"`
 Litres *float64 `json:"litres"`
 ReceiptAt string `json:"receipt_at"`
 CompletedAt string `json:"completed_at"`
}
func initFuelCalibration(db *sql.DB) error {
 _,err:=db.Exec(`
 CREATE TABLE IF NOT EXISTS fuel_calibration_sessions (
 id INTEGER PRIMARY KEY, state TEXT NOT NULL, started_at TEXT NOT NULL,
 baseline REAL, baseline_at TEXT NOT NULL DEFAULT '',
 candidate REAL, candidate_at TEXT NOT NULL DEFAULT '',
 confirmed_at TEXT NOT NULL DEFAULT '',
 before_km REAL, after_km REAL, litres REAL,
 receipt_at TEXT NOT NULL DEFAULT '', completed_at TEXT NOT NULL DEFAULT ''
 );
 CREATE UNIQUE INDEX IF NOT EXISTS idx_fuel_calibration_active
 ON fuel_calibration_sessions ((1)) WHERE state IN ('monitoring','receipt_pending');
 `)
 return err
}
const fuelCalibrationColumns="id,state,started_at,baseline,baseline_at,candidate,candidate_at,confirmed_at,before_km,after_km,litres,receipt_at,completed_at"
type fuelScanner interface{Scan(...interface{})error}
func scanFuelSession(row fuelScanner)(fuelCalibrationSession,error){
 var s fuelCalibrationSession
 err:=row.Scan(&s.ID,&s.State,&s.StartedAt,&s.Baseline,&s.BaselineAt,&s.Candidate,&s.CandidateAt,&s.ConfirmedAt,&s.BeforeKM,&s.AfterKM,&s.Litres,&s.ReceiptAt,&s.CompletedAt)
 return s,err
}
func activeFuelSession(ctx context.Context,db *sql.DB)(fuelCalibrationSession,error){
 return scanFuelSession(db.QueryRowContext(ctx,"SELECT "+fuelCalibrationColumns+" FROM fuel_calibration_sessions WHERE state IN ('monitoring','receipt_pending') ORDER BY id DESC LIMIT 1"))
}
func fuelStamp(t time.Time)string{return t.UTC().Format(time.RFC3339Nano)}

// Detection heuristics, not calibrated fuel units. Normal monitoring is
// deliberately cheap; verification samples the already-received CAN signal
// twenty times as often. Never count a repeated/stale frame as evidence.
const fuelRiseThreshold=20.0
const fuelQuietTolerance=3.0
const fuelBaselineDuration=60*time.Second
const fuelSettleDuration=120*time.Second
const fuelNormalInterval=5*time.Second
const fuelVerifyInterval=250*time.Millisecond
const fuelVerifyMinSamples=400

type fuelDetector struct{
 id int64
 last time.Time
 quietSince time.Time
 quiet float64
 riseSince time.Time
 riseMin,riseMax,riseSum float64
 riseCount int
 source string
}
func(d *fuelDetector) resetRise(){d.riseSince=time.Time{};d.riseCount=0;d.riseSum=0}
func(d *fuelDetector) resetWindow(){d.last=time.Time{};d.quietSince=time.Time{};d.resetRise();d.source=""}
func(d *fuelDetector) observe(s *fuelCalibrationSession,raw float64,source string,now time.Time,km *float64) bool{
 if d.id!=s.ID{*d=fuelDetector{id:s.ID}}
 if s.State!="monitoring"{d.resetWindow();return false}
 if !d.last.IsZero() && now.Equal(d.last)&&d.source==source{return false}
 maxGap:=10*time.Second
 if s.Candidate!=nil{maxGap=2*time.Second}
 if d.last.IsZero()||now.Sub(d.last)>maxGap||now.Before(d.last)||d.source!=source{d.resetWindow()}
 d.last=now;d.source=source
 if s.Baseline!=nil && raw-*s.Baseline>=fuelRiseThreshold {
  changed:=false
  if s.Candidate==nil{
   v:=raw;s.Candidate=&v;s.CandidateAt=fuelStamp(now);changed=true
  }
  // Every sample must remain in a three-count-wide band. An unstable
  // rise restarts verification; a return below threshold rejects it.
  if d.riseSince.IsZero()||math.Max(d.riseMax,raw)-math.Min(d.riseMin,raw)>fuelQuietTolerance{
   d.resetRise();d.riseSince=now;d.riseMin=raw;d.riseMax=raw
  }
  d.riseMin=math.Min(d.riseMin,raw);d.riseMax=math.Max(d.riseMax,raw)
  d.riseSum+=raw;d.riseCount++
  d.quietSince=time.Time{}
  if now.Sub(d.riseSince)>=fuelSettleDuration && d.riseCount>=fuelVerifyMinSamples {
   v:=d.riseSum/float64(d.riseCount);s.Candidate=&v;s.ConfirmedAt=fuelStamp(now);s.AfterKM=km;s.State="receipt_pending";return true
  }
  return changed
 }
 changed:=s.Candidate!=nil
 s.Candidate=nil;s.CandidateAt="";d.resetRise()
 if d.quietSince.IsZero()||math.Abs(raw-d.quiet)>fuelQuietTolerance{
  d.quietSince=now;d.quiet=raw
 }
 if now.Sub(d.quietSince)>=fuelBaselineDuration {
  // Track settled depletion, not individual low excursions.
  if s.Baseline==nil||raw<*s.Baseline-fuelQuietTolerance{
   v:=raw;s.Baseline=&v;s.BaselineAt=fuelStamp(now);s.BeforeKM=km;changed=true
  }
  d.quietSince=now;d.quiet=raw
 }
 return changed
}
func(a *App) runFuelCalibration(ctx context.Context){
 timer:=time.NewTimer(fuelNormalInterval);defer timer.Stop()
 detector:=fuelDetector{}
 sample:=func() time.Duration{
   s,err:=activeFuelSession(ctx,a.db)
   if errors.Is(err,sql.ErrNoRows){detector=fuelDetector{};return fuelNormalInterval}
   if err!=nil{if ctx.Err()==nil{log.Printf("Fuel calibration read: %v",err)};detector.resetWindow();return fuelNormalInterval}
   if s.State!="monitoring"{detector=fuelDetector{};return fuelNormalInterval}
   interval:=fuelNormalInterval
   if s.Candidate!=nil{interval=fuelVerifyInterval}
   var reading *liveSignalReading
   for _,r:=range a.currentLiveSignals(){if r.ID=="fuel_sender_raw"&&r.State=="live"&&r.Value!=nil{v:=r;reading=&v;break}}
   if reading==nil{detector.resetWindow();return fuelNormalInterval}
   stamp,e:=time.Parse(time.RFC3339Nano,reading.UpdatedAt)
   if e!=nil||time.Since(stamp)>2*time.Second||time.Since(stamp)<0{detector.resetWindow();return interval}
   var km *float64
   if a.capture!=nil{if v,ok:=a.capture.passiveOdometer();ok{n:=float64(v);km=&n}}
   if detector.observe(&s,*reading.Value,reading.Source,stamp,km){
    _,err=a.db.ExecContext(ctx,"UPDATE fuel_calibration_sessions SET state=?,baseline=?,baseline_at=?,candidate=?,candidate_at=?,confirmed_at=?,before_km=?,after_km=? WHERE id=? AND state='monitoring'",s.State,s.Baseline,s.BaselineAt,s.Candidate,s.CandidateAt,s.ConfirmedAt,s.BeforeKM,s.AfterKM,s.ID)
    if err!=nil&&ctx.Err()==nil{log.Printf("Fuel calibration write: %v",err)}
   }
   if s.State=="monitoring"&&s.Candidate!=nil{return fuelVerifyInterval}
   return fuelNormalInterval
 }
 for{select{case <-ctx.Done():return;case <-timer.C:timer.Reset(sample())}}
}
func(a *App) handleFuelCalibration(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 fail:=func(status int,msg string){writeJSON(w,status,map[string]string{"error":msg})}
 ctx:=r.Context()
 if r.Method==http.MethodPost{
  var req struct{Action string `json:"action"`;ID int64 `json:"id"`;Litres float64 `json:"litres"`;ReceiptAt string `json:"receipt_at"`}
  if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,8192)).Decode(&req);err!=nil{fail(400,"Invalid request");return}
  var result sql.Result;var err error
  switch req.Action{
  case "start":
   result,err=a.db.ExecContext(ctx,"INSERT INTO fuel_calibration_sessions(state,started_at) SELECT 'monitoring',? WHERE NOT EXISTS (SELECT 1 FROM fuel_calibration_sessions WHERE state IN ('monitoring','receipt_pending'))",fuelStamp(time.Now()))
  case "cancel":
   result,err=a.db.ExecContext(ctx,"UPDATE fuel_calibration_sessions SET state='cancelled',completed_at=? WHERE id=? AND state IN ('monitoring','receipt_pending')",fuelStamp(time.Now()),req.ID)
  case "resume":
   result,err=a.db.ExecContext(ctx,"UPDATE fuel_calibration_sessions SET state='monitoring',baseline=NULL,baseline_at='',candidate=NULL,candidate_at='',confirmed_at='',before_km=NULL,after_km=NULL WHERE id=? AND state='receipt_pending'",req.ID)
  case "complete":
   if math.IsNaN(req.Litres)||math.IsInf(req.Litres,0)||req.Litres<=0||req.Litres>200{fail(400,"Enter the exact litres from the receipt (0–200 L)");return}
   receipt,e:=time.Parse(time.RFC3339,req.ReceiptAt)
   if e!=nil||receipt.After(time.Now().Add(5*time.Minute)){fail(400,"Enter a valid receipt date and time");return}
   result,err=a.db.ExecContext(ctx,"UPDATE fuel_calibration_sessions SET state='complete',litres=?,receipt_at=?,completed_at=? WHERE id=? AND state='receipt_pending' AND candidate-baseline>=?",req.Litres,fuelStamp(receipt),fuelStamp(time.Now()),req.ID,fuelRiseThreshold)
  default:fail(400,"Unknown action");return
  }
  if err!=nil{fail(500,"Could not save calibration");return}
  n,err:=result.RowsAffected();if err!=nil||n!=1{fail(409,"Calibration state changed; refresh and try again");return}
 }else if r.Method!=http.MethodGet{w.Header().Set("Allow","GET, POST");fail(405,"GET or POST required");return}
 rows,err:=a.db.QueryContext(ctx,"SELECT "+fuelCalibrationColumns+" FROM fuel_calibration_sessions ORDER BY id DESC LIMIT 100")
 if err!=nil{fail(500,"Could not load calibration");return}
 sessions:=[]fuelCalibrationSession{}
 for rows.Next(){s,e:=scanFuelSession(rows);if e!=nil{rows.Close();fail(500,"Could not load calibration");return};sessions=append(sessions,s)}
 err=rows.Err();rows.Close();if err!=nil{fail(500,"Could not load calibration");return}
 writeJSON(w,200,map[string]interface{}{"sessions":sessions,"rise_threshold":fuelRiseThreshold,"settle_seconds":int(fuelSettleDuration/time.Second),"normal_interval_ms":int(fuelNormalInterval/time.Millisecond),"verification_interval_ms":int(fuelVerifyInterval/time.Millisecond),"minimum_verification_samples":fuelVerifyMinSamples})
}
