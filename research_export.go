package main

import (
 "context"
 "encoding/hex"
 "encoding/json"
 "errors"
)

// Frame export is bounded by both row count and the original batch bounds.
// Generated code never receives a live database handle.
type researchFrame struct {
 ID int64 `json:"id"`
 CaptureID *int64 `json:"capture_id"`
 Timestamp string `json:"timestamp"`
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 Data string `json:"data_hex"`
}

func(r *researchService) exportBatch(ctx context.Context,batchID int64)(json.RawMessage,error){
 var first,last int64
 var summary string
 if err:=r.db.QueryRowContext(ctx,"SELECT first_frame,last_frame,summary FROM research_batches WHERE id=?",batchID).Scan(&first,&last,&summary);err!=nil{return nil,err}
 if first<=0||last<first||!json.Valid([]byte(summary)){return nil,errors.New("invalid research batch")}
 rows,err:=r.source.QueryContext(ctx,`SELECT id,capture_id,timestamp,interface,can_id,is_extended,dlc,data FROM can_frames
 WHERE id BETWEEN ? AND ? AND interface IN ('can0','can1') AND is_remote=0 AND is_error=0
 AND dlc BETWEEN 0 AND 8 AND length(data)>=dlc ORDER BY id LIMIT 2048`,first,last)
 if err!=nil{return nil,err};defer rows.Close()
 frames:=make([]researchFrame,0,2048)
 for rows.Next(){
 var f researchFrame;var data []byte
 if err:=rows.Scan(&f.ID,&f.CaptureID,&f.Timestamp,&f.Interface,&f.CANID,&f.Extended,&f.DLC,&data);err!=nil{return nil,err}
 f.Data=hex.EncodeToString(data[:f.DLC]);frames=append(frames,f)
 }
 if err=rows.Err();err!=nil{return nil,err}
 if len(frames)==0{return nil,errors.New("original physical frames no longer available")}
 payload,err:=json.Marshal(struct{
 BatchID int64 `json:"batch_id"`
 First int64 `json:"first_frame"`
 Last int64 `json:"last_frame"`
 Profiles json.RawMessage `json:"profiles"`
 Frames []researchFrame `json:"frames"`
 }{batchID,first,last,json.RawMessage(summary),frames})
 if err!=nil{return nil,err}
 if len(payload)>512*1024{return nil,errors.New("historical export exceeds sandbox input budget")}
 return payload,nil
}
