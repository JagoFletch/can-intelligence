package main

import (
 "context"
 "database/sql"
 "errors"
 "time"
)

type investigationDecoder struct {
 Name string `json:"name"`
 Kind string `json:"kind"`
 Unit string `json:"unit"`
 Status string `json:"status"`
 Interface string `json:"interface,omitempty"`
 CANID *uint32 `json:"can_id,omitempty"`
 DID *uint16 `json:"did,omitempty"`
 StartBit *int `json:"start_bit,omitempty"`
 BitLength *int `json:"bit_length,omitempty"`
 ByteOrder string `json:"byte_order,omitempty"`
 Extended *bool `json:"extended,omitempty"`
 Signed *bool `json:"signed,omitempty"`
 Scale *float64 `json:"scale,omitempty"`
 Offset *float64 `json:"offset,omitempty"`
}
func(r *researchService) installedDecoders(parent context.Context)([]investigationDecoder,error){
 ctx,cancel:=context.WithTimeout(parent,1500*time.Millisecond);defer cancel()
 out:=make([]investigationDecoder,0)
 for _,d:=range liveSignalCatalogue{
 for _,s:=range d.Sources{
 id:=uint32(s.CANID)
 out=append(out,investigationDecoder{Name:d.Name,Kind:"built-in passive",Unit:d.Unit,Status:d.Confidence,Interface:s.Interface,CANID:&id})
 }
 }
 out=append(out,investigationDecoder{Name:"Odometer",Kind:"built-in passive",Unit:"km",Status:"provisional existing decoder, not independent validation",Interface:"can0",CANID:researchUint32(0x342)})
 confirmed:=map[string]bool{}
 rows,err:=r.source.QueryContext(ctx,"SELECT candidate_id FROM confirmed_diagnostic_discoveries LIMIT 200")
 if err!=nil{return nil,err}
 for rows.Next(){var id string;if err=rows.Scan(&id);err!=nil{rows.Close();return nil,err};confirmed[id]=true}
 err=rows.Err();rows.Close();if err!=nil{return nil,err}
 for _,d:=range diagnosticCandidates{
 did,scale,offset:=d.DID,d.Scale,d.Offset
 status:="diagnostic candidate; applicability unverified"
 if confirmed[d.ID]{status="saved diagnostic discovery; independent validation not implied"}
 out=append(out,investigationDecoder{Name:d.Name,Kind:"diagnostic read definition",Unit:d.Unit,Status:status,Interface:"can0",DID:&did,Scale:&scale,Offset:&offset})
 }
 rows,err=r.source.QueryContext(ctx,`SELECT d.name,d.unit,d.status,n.interface,d.can_id,d.is_extended,d.start_bit,d.bit_length,d.byte_order,d.signed,d.scale,d.offset
 FROM manual_field_discoveries d JOIN networks n ON n.id=d.network_id WHERE n.interface IN ('can0','can1') ORDER BY d.id DESC LIMIT 200`)
 if err!=nil{return nil,err};defer rows.Close()
 for rows.Next(){
 var d investigationDecoder;var cid uint32;var start,length int;var extended,signed bool;var scale,offset float64
 if err=rows.Scan(&d.Name,&d.Unit,&d.Status,&d.Interface,&cid,&extended,&start,&length,&d.ByteOrder,&signed,&scale,&offset);err!=nil{return nil,err}
 d.Kind="manual field definition";d.CANID=&cid;d.Extended=&extended;d.StartBit=&start;d.BitLength=&length;d.Signed=&signed;d.Scale=&scale;d.Offset=&offset
 out=append(out,d)
 }
 return out,rows.Err()
}
func researchUint32(v uint32)*uint32{return &v}

type investigationCapture struct {
 ID int64 `json:"id"`
 Interface string `json:"interface"`
 Bitrate *int64 `json:"bitrate,omitempty"`
 FrameCount int64 `json:"frame_count"`
 FirstFrame int64 `json:"first_frame"`
 LastFrame int64 `json:"last_frame"`
}
func(r *researchService) captureChoices(parent context.Context,bus string,before int64)([]investigationCapture,error){
 if bus!="can0"&&bus!="can1"{return nil,errors.New("physical bus required")}
 ctx,cancel:=context.WithTimeout(parent,1500*time.Millisecond);defer cancel()
 if before<=0{before=9223372036854775807}
 rows,err:=r.source.QueryContext(ctx,`SELECT id,interface,bitrate,frame_count FROM captures
 WHERE id<? AND interface=? AND ended_at IS NOT NULL AND frame_count>0 ORDER BY id DESC LIMIT 20`,before,bus)
 if err!=nil{return nil,err}
 out:=make([]investigationCapture,0,20)
 for rows.Next(){var c investigationCapture;if err=rows.Scan(&c.ID,&c.Interface,&c.Bitrate,&c.FrameCount);err!=nil{rows.Close();return nil,err};out=append(out,c)}
 err=rows.Err();rows.Close();if err!=nil{return nil,err}
 // Each endpoint lookup uses the existing capture index and stops after one row.
 for i:=range out{
 c:=&out[i]
 if err=r.source.QueryRowContext(ctx,"SELECT id FROM can_frames INDEXED BY idx_frames_capture WHERE capture_id=? ORDER BY id LIMIT 1",c.ID).Scan(&c.FirstFrame);err!=nil&&err!=sql.ErrNoRows{return nil,err}
 if err=r.source.QueryRowContext(ctx,"SELECT id FROM can_frames INDEXED BY idx_frames_capture WHERE capture_id=? ORDER BY id DESC LIMIT 1",c.ID).Scan(&c.LastFrame);err!=nil&&err!=sql.ErrNoRows{return nil,err}
 }
 filtered:=out[:0];for _,c:=range out{if c.FirstFrame>0&&c.LastFrame>=c.FirstFrame{filtered=append(filtered,c)}}
 return filtered,nil
}
