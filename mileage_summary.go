package main
import ("database/sql";"encoding/json";"net/http";"net/url";"os";"time")
type mileageRecord struct {
 ShiftDate string `json:"shift_date"`
 ShiftStart string `json:"shift_start_at"`
 ShiftEnd string `json:"shift_end_at"`
 FirstDelivery string `json:"first_delivery_time_at"`
 StopCount *int `json:"stop_count"`
 StartMiles *float64 `json:"mileage_start"`
 EndMiles *float64 `json:"end_mileage"`
 StartPending bool `json:"mileage_start_pending"`
 EndPending bool `json:"end_mileage_pending"`
}
func mileageSnapshot(path string)(string,mileageRecord,error){
 var record mileageRecord;var state,raw string
 u:=url.URL{Scheme:"file",Path:path,RawQuery:"mode=ro&_busy_timeout=300"}
 db,err:=sql.Open("sqlite3",u.String());if err!=nil{return "",record,err};defer db.Close()
 err=db.QueryRow("SELECT state,record FROM shifts ORDER BY id DESC LIMIT 1").Scan(&state,&raw)
 if err==sql.ErrNoRows{return "idle",record,nil};if err!=nil{return "",record,err}
 err=json.Unmarshal([]byte(raw),&record);return state,record,err
}
func(a *App)handleMileageSummary(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodGet{w.Header().Set("Allow","GET");w.WriteHeader(405);return}
 path:=os.Getenv("MILEAGE_LOGGER_DB");if path==""{path="/home/mileage/mileage-logger.db"}
 state,record,err:=mileageSnapshot(path);if err!=nil{writeJSON(w,200,map[string]any{"available":false});return}
 result:=map[string]any{"available":true,"state":state,"record":record,"server_time":time.Now().UTC()}
 if record.StartMiles!=nil&&state=="complete"&&record.EndMiles!=nil&&*record.EndMiles>=*record.StartMiles{result["distance_miles"]=*record.EndMiles-*record.StartMiles}
 if record.StartMiles!=nil&&state!="complete"&&state!="cancelled"&&a.capture!=nil{if km,ok:=a.capture.passiveOdometer();ok{miles:=float64(int(float64(km)/1.609344));if miles>=*record.StartMiles{result["distance_miles"]=miles-*record.StartMiles;result["distance_provisional"]=true}}}
 writeJSON(w,200,result)
}
