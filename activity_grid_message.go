package main
import (
 "fmt"
 "net/http"
 "sort"
 "strconv"
)
func (a *App) handleActivityGridMessage(w http.ResponseWriter,r *http.Request) {
 if r.Method!=http.MethodGet { w.Header().Set("Allow","GET");writeJSON(w,405,map[string]string{"error":"GET required"});return }
 sid,e:=strconv.ParseInt(r.URL.Query().Get("session_id"),10,64);if e!=nil||sid<=0 { writeJSON(w,400,map[string]string{"error":"Valid session_id required"});return }
 cid,e:=strconv.ParseInt(r.URL.Query().Get("can_id"),0,64);if e!=nil||cid<0||cid>0x1fffffff { writeJSON(w,400,map[string]string{"error":"Valid CAN ID required"});return }
 ext:=0;if r.URL.Query().Get("extended")=="1" { ext=1 }
 var network,start,end int64;var mode,status string
 e=a.db.QueryRow("SELECT network_id,start_frame_id,COALESCE(end_frame_id,(SELECT COALESCE(MAX(id),0) FROM can_frames)),analysis_mode,status FROM activity_sessions WHERE id=?",sid).Scan(&network,&start,&end,&mode,&status)
 if e!=nil { writeJSON(w,404,map[string]string{"error":"Activity session not found"});return };if mode!=activityModeGrid { writeJSON(w,409,map[string]string{"error":"Session is not in Live CAN grid mode"});return }
 rows,e:=a.db.Query("SELECT timestamp,dlc,data FROM (SELECT f.id,f.timestamp,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id>=? AND f.id<=? AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id DESC LIMIT 1000) ORDER BY id ASC",network,cid,ext,start,end)
 if e!=nil { writeJSON(w,500,map[string]string{"error":"Cannot read selected CAN message: "+e.Error()});return };defer rows.Close()
 message:=rawActivityMessage{NetworkID:network,CANID:cid,CANIDHex:fmt.Sprintf("0x%X",cid),Extended:ext!=0};bytes:=map[int]*rawByteAccumulator{};order:=[]int{}
 for rows.Next() { var timestamp string;var dlc int;var data []byte;if e=rows.Scan(&timestamp,&dlc,&data);e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if dlc<0||dlc>8 { continue };if len(data)>dlc { data=data[:dlc] };if len(data)>8 { data=data[:8] };if message.Frames==0 { message.FirstSeen=timestamp };message.Frames++;message.DLC=dlc;message.LastSeen=timestamp
  for i,value:=range data { b:=bytes[i];if b==nil { b=&rawByteAccumulator{values:map[byte]struct{}{},first:value,last:value,min:value,max:value};bytes[i]=b;order=append(order,i) };if b.samples>0&&b.last!=value { b.changes++ };if value<b.min { b.min=value };if value>b.max { b.max=value };b.last=value;b.samples++;b.values[value]=struct{}{};for bitIndex:=0;bitIndex<8;bitIndex++ { bit:=(value>>uint(bitIndex))&1;v:=&b.bits[bitIndex];if bit==0 { v.zeros++ } else { v.ones++ };if v.samples==0 { v.first=bit } else if v.last!=bit { v.transitions++ };v.last=bit;v.samples++ } }
 }
 if e=rows.Err();e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if e=rows.Close();e!=nil { writeJSON(w,500,map[string]string{"error":e.Error()});return };if message.Frames==0 { writeJSON(w,404,map[string]string{"error":"This CAN ID was not observed in the selected session"});return }
 sort.Ints(order);for _,i:=range order { b:=bytes[i];item:=rawActivityByte{Index:i,StartBit:i*8,BitLength:8,ByteOrder:"little_endian",Samples:b.samples,UniqueValues:len(b.values),Changes:b.changes,FirstValue:int(b.first),LastValue:int(b.last),Minimum:int(b.min),Maximum:int(b.max)};for bitIndex,v:=range b.bits { item.Bits=append(item.Bits,rawActivityBit{StartBit:i*8+bitIndex,BitLength:1,ByteOrder:"little_endian",Samples:v.samples,ZeroCount:v.zeros,OneCount:v.ones,Transitions:v.transitions,FirstValue:int(v.first),LastValue:int(v.last)}) };message.Bytes=append(message.Bytes,item) }
 filters,filterErr:=a.activityGridFieldFilters(sid,cid,ext!=0);if filterErr!=nil { writeJSON(w,500,map[string]string{"error":"Cannot read field filter state: "+filterErr.Error()});return }
 writeJSON(w,200,map[string]any{"session_id":sid,"message":message,"field_filters":filters,"sample_limit":1000,"samples_truncated":message.Frames>=1000,"can_save_discoveries":status=="completed"||status=="interrupted"})
}
