package main
import ("net/http"; "time"; "strconv"; "encoding/json"; "math")
type liveKey struct { network int64; id uint32; extended bool }
type liveSample struct { frame parsedCANFrame; capture int64; at time.Time }
const liveTTL = 2*time.Second
// Caller holds m.mu. Bounded independently of recording sessions.
func (m *CaptureManager) rememberLiveFrame(s *captureSession,f parsedCANFrame){
 if f.remote||f.error{return}
 if m.liveSamples==nil{m.liveSamples=make(map[liveKey]liveSample)}
 k:=liveKey{s.networkID,f.canID,f.extended}
 if _,ok:=m.liveSamples[k];!ok&&len(m.liveSamples)>=4096{return}
 m.liveSamples[k]=liveSample{f,s.id,time.Now()}
}
func (m *CaptureManager) liveFrame(k liveKey)(parsedCANFrame,bool){
 m.mu.Lock();defer m.mu.Unlock()
 s,ok:=m.liveSamples[k]; if !ok{return parsedCANFrame{},false}
 status:=m.statuses[s.frame.iface]
 return s.frame,status.Running&&status.CaptureID==s.capture&&time.Since(s.at)<=liveTTL
}
type liveSignal struct {
 ID int64 `json:"id"`
 Name string `json:"name"`
 Category string `json:"category"`
 Unit string `json:"unit"`
 Status string `json:"status"`
 Minimum *float64 `json:"minimum,omitempty"`
 Maximum *float64 `json:"maximum,omitempty"`
 Value *float64 `json:"value"`
 Label string `json:"label,omitempty"`
 Raw string `json:"raw,omitempty"`
 Available bool `json:"available"`
}
func decodeLiveValue(f parsedCANFrame,start,length int,signed bool,scale,offset float64,labels map[string]string)(float64,string,string,bool){
 raw,ok:=extractLittleEndianRaw(f.data,start,length);if !ok{return 0,"","",false}
 n:=float64(raw);key:=strconv.FormatUint(raw,10)
 if signed{v:=signedSignalValue(raw,length);n=float64(v);key=strconv.FormatInt(v,10)}
 value:=n*scale+offset
 return value,key,labels[key],!math.IsNaN(value)&&!math.IsInf(value,0)
}
func(a *App)handleLiveTelemetry(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodGet{w.Header().Set("Allow","GET");w.WriteHeader(405);return}
 rows,err:=a.db.QueryContext(r.Context(),`SELECT id,network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,unit,status,signed,scale,offset,value_map,minimum,maximum FROM manual_field_discoveries ORDER BY category,name,id`)
 if err!=nil{writeJSON(w,500,map[string]string{"error":"Signal catalogue unavailable"});return};defer rows.Close()
 items:=make([]liveSignal,0)
 for rows.Next(){
 var v liveSignal;var network int64;var canID uint32;var ext,signed,start,length int;var order,labelsJSON string;var scale,offset float64
 if err=rows.Scan(&v.ID,&network,&canID,&ext,&start,&length,&order,&v.Name,&v.Category,&v.Unit,&v.Status,&signed,&scale,&offset,&labelsJSON,&v.Minimum,&v.Maximum);err!=nil{writeJSON(w,500,map[string]string{"error":"Signal catalogue unreadable"});return}
 if a.capture!=nil&&order=="little_endian"{
 if f,ok:=a.capture.liveFrame(liveKey{network,canID,ext!=0});ok{var labels map[string]string;_ = json.Unmarshal([]byte(labelsJSON),&labels);if n,raw,label,ok:=decodeLiveValue(f,start,length,signed!=0,scale,offset,labels);ok{v.Value=&n;v.Raw=raw;v.Label=label;v.Available=true}}
 }
 items=append(items,v)
 }
 if rows.Err()!=nil{writeJSON(w,500,map[string]string{"error":"Signal catalogue incomplete"});return}
 mode,_:=readMileageMode()
 writeJSON(w,200,map[string]any{"version":1,"mode":mode,"signals":items,"freshness_ms":2000})
}
