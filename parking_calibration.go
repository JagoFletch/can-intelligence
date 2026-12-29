package main

import (
 "database/sql"
 "encoding/json"
 "fmt"
 "math"
 "net/http"
 "sort"
 "time"
)

type parkingPoint struct {
 ID int64 `json:"id"`
 Raw int `json:"raw"`
 CM *float64 `json:"cm"`
 At string `json:"at"`
}
type parkingKnot struct {
 Raw int `json:"raw"`
 CM float64 `json:"cm"`
}
func initParkingCalibration(db *sql.DB) error {
 _,err:=db.Exec("CREATE TABLE IF NOT EXISTS parking_calibration_samples (id INTEGER PRIMARY KEY, raw INTEGER NOT NULL CHECK(raw BETWEEN 1 AND 31), cm REAL CHECK(cm > 0 AND cm <= 300), sampled_at TEXT NOT NULL); CREATE TABLE IF NOT EXISTS parking_calibration_curve (id INTEGER PRIMARY KEY CHECK(id=1), knots TEXT NOT NULL, saved_at TEXT NOT NULL)")
 if err!=nil{return err}
 // Existing records belong to rear outer right. Preserve their IDs and saved curve.
 rows,err:=db.Query("PRAGMA table_info(parking_calibration_samples)")
 if err!=nil{return err}
 hasSensor:=false
 for rows.Next(){var cid,nn,pk int;var name,typ string;var def sql.NullString;if err=rows.Scan(&cid,&name,&typ,&nn,&def,&pk);err!=nil{rows.Close();return err};if name=="sensor"{hasSensor=true}}
 err=rows.Err();rows.Close();if err!=nil{return err}
 if !hasSensor{if _,err=db.Exec("ALTER TABLE parking_calibration_samples ADD COLUMN sensor INTEGER NOT NULL DEFAULT 3 CHECK(sensor BETWEEN 0 AND 3)");err!=nil{return err}}
 _,err=db.Exec("CREATE TABLE IF NOT EXISTS parking_sensor_curves (sensor INTEGER PRIMARY KEY CHECK(sensor BETWEEN 0 AND 3), knots TEXT NOT NULL, saved_at TEXT NOT NULL); INSERT OR IGNORE INTO parking_sensor_curves(sensor,knots,saved_at) SELECT 3,knots,saved_at FROM parking_calibration_curve WHERE id=1")
 return err
}
func parkingPoints(db *sql.DB, sensors ...int) ([]parkingPoint,error) {
 sensor:=3;if len(sensors)>0{sensor=sensors[0]}
 rows,err:=db.Query("SELECT id,raw,cm,sampled_at FROM parking_calibration_samples WHERE sensor=? ORDER BY id",sensor)
 if err!=nil{return nil,err}; defer rows.Close()
 out:=[]parkingPoint{}
 for rows.Next(){var p parkingPoint; if err=rows.Scan(&p.ID,&p.Raw,&p.CM,&p.At);err!=nil{return nil,err};out=append(out,p)}
 return out,rows.Err()
}
// Median per raw code; reject contradictory distance ordering instead of hiding it.
// Code 31 is excluded from interpolation because it may be saturated.
func fitParkingCurve(points []parkingPoint) ([]parkingKnot,error) {
 groups:=map[int][]float64{}
 for _,p:=range points {if p.CM!=nil && p.Raw>=1 && p.Raw<31 && *p.CM>0 && *p.CM<=300 && !math.IsNaN(*p.CM){groups[p.Raw]=append(groups[p.Raw],*p.CM)}}
 knots:=[]parkingKnot{}
 for raw,vals:=range groups {sort.Float64s(vals); mid:=len(vals)/2; v:=vals[mid];if len(vals)%2==0{v=(v+vals[mid-1])/2};knots=append(knots,parkingKnot{raw,v})}
 sort.Slice(knots,func(i,j int)bool{return knots[i].Raw<knots[j].Raw})
 if len(knots)<3{return nil,fmt.Errorf("Need at least three distinct non-saturated codes (1–30)")}
 for i:=1;i<len(knots);i++{if knots[i].CM>=knots[i-1].CM{return nil,fmt.Errorf("Distances must decrease as raw codes increase; review conflicting samples")}}
 return knots,nil
}
func (a *App) handleParkingCalibration(w http.ResponseWriter,r *http.Request){
 fail:=func(code int,msg string){writeJSON(w,code,map[string]string{"error":msg})}
 sensor:=3
 if v:=r.URL.Query().Get("sensor");v!=""{if _,err:=fmt.Sscanf(v,"%d",&sensor);err!=nil||sensor<0||sensor>3||v!=fmt.Sprint(sensor){fail(400,"Invalid sensor");return}}
 if r.Method==http.MethodPost {
  var q struct{Action string `json:"action"`; ID int64 `json:"id"`; CM float64 `json:"cm"`}
  if json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&q)!=nil{fail(400,"Invalid request");return}
  var err error
  switch q.Action {
  case "snapshot":
   source,e:=selectedCaptureSource()
   if e!=nil||source.networkType!="physical"||source.interfaceName!="can0"||a.capture==nil{fail(409,"Physical CAN unavailable");return}
   reading,ok:=a.capture.freshParkingReading()
   if !ok||!reading.Active||reading.Raw[sensor]==0{fail(409,"No fresh active detection for selected sensor");return}
   if !reading.Stable[sensor]{fail(409,"Hold obstacle still until the reading is stable");return}
   _,err=a.db.Exec("INSERT INTO parking_calibration_samples(sensor,raw,sampled_at) VALUES(?,?,?)",sensor,reading.Raw[sensor],time.Now().UTC().Format(time.RFC3339Nano))
  case "measure":
   if q.ID<=0||q.CM<=0||q.CM>300||math.IsNaN(q.CM){fail(400,"Enter a distance between 0 and 300 cm");return}
   var result sql.Result
   result,err=a.db.Exec("UPDATE parking_calibration_samples SET cm=? WHERE id=? AND sensor=?",q.CM,q.ID,sensor)
   if err==nil{n,_:=result.RowsAffected();if n!=1{fail(404,"Snapshot not found");return}}
  case "delete":
   _,err=a.db.Exec("DELETE FROM parking_calibration_samples WHERE id=? AND sensor=?",q.ID,sensor)
  case "save":
   points,e:=parkingPoints(a.db,sensor);if e!=nil{fail(500,e.Error());return}
   knots,e:=fitParkingCurve(points);if e!=nil{fail(409,e.Error());return}
   b,e:=json.Marshal(knots);if e!=nil{fail(500,e.Error());return}
   _,err=a.db.Exec("INSERT INTO parking_sensor_curves(sensor,knots,saved_at) VALUES(?,?,?) ON CONFLICT(sensor) DO UPDATE SET knots=excluded.knots,saved_at=excluded.saved_at",sensor,string(b),time.Now().UTC().Format(time.RFC3339Nano))
  default:fail(400,"Unknown action");return
  }
  if err!=nil{fail(500,err.Error());return}
 } else if r.Method!=http.MethodGet{fail(405,"GET or POST required");return}
 points,err:=parkingPoints(a.db,sensor);if err!=nil{fail(500,err.Error());return}
 knots:=[]parkingKnot{};var raw,saved string
 err=a.db.QueryRow("SELECT knots,saved_at FROM parking_sensor_curves WHERE sensor=?",sensor).Scan(&raw,&saved)
 if err==nil{if json.Unmarshal([]byte(raw),&knots)!=nil{fail(500,"Invalid stored curve");return}}else if err!=sql.ErrNoRows{fail(500,err.Error());return}
 writeJSON(w,200,map[string]interface{}{"samples":points,"knots":knots,"saved_at":saved})
}
