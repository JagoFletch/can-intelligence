package main

import (
 "context"
 "encoding/hex"
 "encoding/json"
 "errors"
 "time"
)

func(r *researchService) readTargetedFrames(parent context.Context,q investigationQuery)(json.RawMessage,error){
 if err:=q.validate();err!=nil{return nil,err}
 ctx,cancel:=context.WithTimeout(parent,1500*time.Millisecond);defer cancel()
 // Force the primary-key range rather than allowing a global CAN-ID index
 // search followed by filtering. The caller selects an actual capture window.
 rows,err:=r.source.QueryContext(ctx,`SELECT id,capture_id,timestamp,interface,can_id,is_extended,dlc,data FROM can_frames NOT INDEXED
 WHERE id BETWEEN ? AND ? AND capture_id=? AND interface=? AND can_id=? AND is_extended=?
 AND is_remote=0 AND is_error=0 AND dlc BETWEEN 0 AND 8 AND length(data)>=dlc ORDER BY id LIMIT ?`,
 q.FirstFrame,q.LastFrame,q.CaptureID,q.Interface,q.CANID,q.Extended,q.Limit+1)
 if err!=nil{return nil,err};defer rows.Close()
 frames:=make([]researchFrame,0,q.Limit)
 truncated:=false
 for rows.Next(){
 var f researchFrame;var data []byte
 if err=rows.Scan(&f.ID,&f.CaptureID,&f.Timestamp,&f.Interface,&f.CANID,&f.Extended,&f.DLC,&data);err!=nil{return nil,err}
 if len(frames)==q.Limit{truncated=true;break}
 f.Data=hex.EncodeToString(data[:f.DLC]);frames=append(frames,f)
 }
 if err=rows.Err();err!=nil{return nil,err}
 payload,err:=json.Marshal(map[string]any{"query":q,"frames":frames,"truncated":truncated,"coverage":"Only the requested frame window; absence is not proof of absence elsewhere."})
 if err!=nil{return nil,err}
 if len(payload)>128*1024{return nil,errors.New("targeted evidence exceeds export limit")}
 return payload,nil
}
