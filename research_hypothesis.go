package main

import (
 "context"
 "database/sql"
 "encoding/hex"
 "encoding/json"
 "errors"
 "math"
 "strings"
)

type passiveHypothesis struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 StartBit int `json:"start_bit"`
 BitLength int `json:"bit_length"`
 ByteOrder string `json:"byte_order"`
 Signed bool `json:"signed"`
 Scale float64 `json:"scale"`
 Offset float64 `json:"offset"`
 Unit string `json:"unit"`
 ExpectedMin float64 `json:"expected_min"`
 ExpectedMax float64 `json:"expected_max"`
}
func(h passiveHypothesis) validate()error{
 if h.Interface!="can0"&&h.Interface!="can1"{return errors.New("physical CAN interface required")}
 if h.CANID<0||h.CANID>0x1fffffff||(!h.Extended&&h.CANID>0x7ff)||h.DLC<1||h.DLC>8||h.StartBit<0||h.StartBit>=h.DLC*8||h.BitLength<1||h.BitLength>32{return errors.New("invalid hypothesis field")}
 switch h.ByteOrder{
 case "little_endian":if h.StartBit+h.BitLength>h.DLC*8{return errors.New("field exceeds payload")}
 case "big_endian":
 // DBC Motorola start bit, using LSB0 numbering within bytes.
 bit:=h.StartBit
 for i:=0;i<h.BitLength;i++{if bit>=h.DLC*8||bit<0{return errors.New("field exceeds payload")};if bit%8==0{bit+=15}else{bit--}}
 default:return errors.New("unsupported byte order")
 }
 for _,n:=range []float64{h.Scale,h.Offset,h.ExpectedMin,h.ExpectedMax}{if math.IsNaN(n)||math.IsInf(n,0)||math.Abs(n)>1e12{return errors.New("invalid numeric definition")}}
 if h.Scale==0||h.ExpectedMin>=h.ExpectedMax||len(h.Unit)>32||strings.TrimSpace(h.Unit)==""{return errors.New("invalid scale, unit or expected range")}
 return nil
}
func(h passiveHypothesis) decode(data []byte)(float64,bool){
 if len(data)!=h.DLC{return 0,false}
 var raw uint64
 if h.ByteOrder=="little_endian"{v,ok:=extractLittleEndianRaw(data,h.StartBit,h.BitLength);if !ok{return 0,false};raw=v}else{
 bit:=h.StartBit
 for i:=0;i<h.BitLength;i++{if bit<0||bit>=len(data)*8{return 0,false};raw=(raw<<1)|uint64((data[bit/8]>>uint(bit%8))&1);if bit%8==0{bit+=15}else{bit--}}
 }
 value:=float64(raw)
 if h.Signed{value=float64(signedSignalValue(raw,h.BitLength))}
 value=value*h.Scale+h.Offset
 return value,!math.IsNaN(value)&&!math.IsInf(value,0)
}

type hypothesisRecord struct {
 ID int64 `json:"id"`
 SourceID int64 `json:"source_id"`
 Definition passiveHypothesis `json:"definition"`
 Expected string `json:"expected"`
}
func(r *researchService) savePassiveHypothesis(ctx context.Context,objective,source int64,h passiveHypothesis,expected string)(hypothesisRecord,error){
 var out hypothesisRecord
 if err:=h.validate();err!=nil{return out,err}
 if len(expected)>500||strings.TrimSpace(expected)==""{return out,errors.New("falsifiable expected observation required")}
 var verified int
 if err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_objective_sources WHERE id=? AND objective_id=? AND verification='retrieved'",source,objective).Scan(&verified);err!=nil{return out,err}
 if verified!=1{return out,errors.New("retrieved source for this objective required")}
 rejected,err:=r.rejectedDefinition(ctx,objective,h);if err!=nil{return out,err};if rejected{return out,errors.New("This exact hypothesis was previously rejected")}
 b,err:=json.Marshal(h);if err!=nil{return out,err}
 _,err=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_objective_hypotheses(objective_id,source_id,definition,expected) VALUES(?,?,?,?)`,objective,source,string(b),expected)
 if err!=nil{return out,err}
 out=hypothesisRecord{SourceID:source,Definition:h,Expected:expected}
 err=r.db.QueryRowContext(ctx,"SELECT id FROM research_objective_hypotheses WHERE objective_id=? AND definition=?",objective,string(b)).Scan(&out.ID)
 return out,err
}
func(r *researchService) hypotheses(ctx context.Context,objective int64)([]hypothesisRecord,error){
 rows,err:=r.db.QueryContext(ctx,`SELECT h.id,h.source_id,h.definition,h.expected FROM research_objective_hypotheses h JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=h.objective_id WHERE h.objective_id=? AND s.verification='retrieved' ORDER BY h.id DESC LIMIT 12`,objective)
 if err!=nil{return nil,err};defer rows.Close()
 out:=make([]hypothesisRecord,0)
 for rows.Next(){var h hypothesisRecord;var def string;if err=rows.Scan(&h.ID,&h.SourceID,&def,&h.Expected);err!=nil{return nil,err};if err=json.Unmarshal([]byte(def),&h.Definition);err!=nil{return nil,err};out=append(out,h)}
 return out,rows.Err()
}

type hypothesisStatistics struct {
 HypothesisID int64 `json:"hypothesis_id"`
 CaptureID int64 `json:"capture_id"`
 FirstFrame int64 `json:"first_frame"`
 LastFrame int64 `json:"last_frame"`
 MatchingFrames int `json:"matching_frames"`
 Decoded int `json:"decoded"`
 InRange int `json:"in_range"`
 Changes int `json:"changes"`
 Truncated bool `json:"truncated"`
 Note string `json:"note"`
}
// No raw data, timestamps or actual values are returned to the provider.
func(r *researchService) testPassiveHypothesis(ctx context.Context,objective,id int64,q investigationQuery)(hypothesisStatistics,error){
 var out hypothesisStatistics
 var raw string
 err:=r.db.QueryRowContext(ctx,`SELECT h.definition FROM research_objective_hypotheses h JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=h.objective_id WHERE h.id=? AND h.objective_id=? AND s.verification='retrieved'`,id,objective).Scan(&raw)
 if err==sql.ErrNoRows{return out,errors.New("source-linked hypothesis required")};if err!=nil{return out,err}
 var h passiveHypothesis
 if err=json.Unmarshal([]byte(raw),&h);err!=nil{return out,err};if err=h.validate();err!=nil{return out,err}
 if q.Interface!=h.Interface||q.CANID!=h.CANID||q.Extended!=h.Extended{return out,errors.New("query does not match hypothesis")}
 evidence,err:=r.targetedEvidence(ctx,q);if err!=nil{return out,err}
 var data struct{Frames []researchFrame `json:"frames"`;Truncated bool `json:"truncated"`}
 if err=json.Unmarshal(evidence,&data);err!=nil{return out,err}
 out=hypothesisStatistics{HypothesisID:id,CaptureID:q.CaptureID,FirstFrame:q.FirstFrame,LastFrame:q.LastFrame,MatchingFrames:len(data.Frames),Truncated:data.Truncated,Note:"Range agreement is not proof of signal identity. Independent reference observations required."}
 var prev float64
 for _,f:=range data.Frames{
 b,err:=hex.DecodeString(f.Data);if err!=nil{continue}
 v,ok:=h.decode(b);if !ok{continue}
 if out.Decoded>0&&v!=prev{out.Changes++};prev=v;out.Decoded++
 if v>=h.ExpectedMin&&v<=h.ExpectedMax{out.InRange++}
 }
 return out,nil
}
