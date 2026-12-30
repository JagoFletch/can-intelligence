package main

import (
 "context"
 "encoding/hex"
 "encoding/json"
 "errors"
 "math"
 "sort"
 "time"
)

type researchPoint struct{ t time.Time; v float64 }
type researchCorrelation struct {
 HypothesisID int64 `json:"hypothesis_id"`
 Reference string `json:"reference"`
 ReferenceConfidence string `json:"reference_confidence"`
 Pairs int `json:"pairs"`
 CandidateChanges int `json:"candidate_changes"`
 ReferenceChanges int `json:"reference_changes"`
 Pearson *float64 `json:"pearson,omitempty"`
 CandidateTruncated bool `json:"candidate_truncated"`
 ReferenceTruncated bool `json:"reference_truncated"`
 Note string `json:"note"`
}
func researchAlign(a,b []researchPoint)(int,int,int,*float64){
 sort.SliceStable(a,func(i,j int)bool{return a[i].t.Before(a[j].t)})
 sort.SliceStable(b,func(i,j int)bool{return b[i].t.Before(b[j].t)})
 var n,ca,cb,j int
 var mx,my,sxx,syy,sxy,px,py float64
 for _,x:=range a{
 for j<len(b)&&b[j].t.Before(x.t.Add(-100*time.Millisecond)){j++}
 if j>=len(b){break}
 k:=j
 for k+1<len(b)&&researchTimeDistance(b[k+1].t,x.t)<researchTimeDistance(b[k].t,x.t){k++}
 y:=b[k]
 if researchTimeDistance(y.t,x.t)>100*time.Millisecond{continue}
 j=k+1 // Never reuse the same reference observation.
 if n>0{if x.v!=px{ca++};if y.v!=py{cb++}}
 px,py=x.v,y.v;n++
 dx,dy:=x.v-mx,y.v-my
 mx+=dx/float64(n);my+=dy/float64(n)
 sxx+=dx*(x.v-mx);syy+=dy*(y.v-my);sxy+=dx*(y.v-my)
 }
 if n<10||ca<3||cb<3||sxx<=0||syy<=0{return n,ca,cb,nil}
 c:=sxy/math.Sqrt(sxx*syy)
 if math.IsNaN(c)||math.IsInf(c,0){return n,ca,cb,nil}
 c=math.Max(-1,math.Min(1,c))
 return n,ca,cb,&c
}
func researchTimeDistance(a,b time.Time)time.Duration{d:=a.Sub(b);if d<0{return -d};return d}
func(r *researchService) correlation(ctx context.Context,objective,id int64,q investigationQuery,reference string,ref investigationQuery)(researchCorrelation,error){
 out:=researchCorrelation{HypothesisID:id,Reference:reference,Note:"Nearest unique samples within 100 ms; correlation is not identity or calibration. Check independent conditions."}
 var raw string
 if err:=r.db.QueryRowContext(ctx,`SELECT h.definition FROM research_objective_hypotheses h JOIN research_objective_sources s ON s.id=h.source_id AND s.objective_id=h.objective_id WHERE h.id=? AND h.objective_id=? AND s.verification='retrieved'`,id,objective).Scan(&raw);err!=nil{return out,err}
 var h passiveHypothesis
 if err:=json.Unmarshal([]byte(raw),&h);err!=nil{return out,err}
 if err:=h.validate();err!=nil{return out,err}
 if q.Interface!=h.Interface||q.CANID!=h.CANID||q.Extended!=h.Extended{return out,errors.New("candidate query does not match hypothesis")}
 if q.Interface==ref.Interface&&q.CANID==ref.CANID{return out,errors.New("same-message reference is not independent")}
 var decode func(parsedCANFrame)(float64,bool)
 for _,d:=range liveSignalCatalogue{
 if d.ID!=reference{continue}
 for _,s:=range d.Sources{
 if s.Interface==ref.Interface&&int64(s.CANID)==ref.CANID&&!ref.Extended&&s.Decode!=nil{decode=s.Decode;out.ReferenceConfidence=d.Confidence;break}
 }
 }
 if decode==nil{return out,errors.New("reference must match an existing passive decoder")}
 // Independent per-capture queries remain bounded; alignment uses timestamps locally.
 read:=func(q investigationQuery,fn func(researchFrame,[]byte)(float64,bool))([]researchPoint,bool,error){
 raw,err:=r.targetedEvidence(ctx,q);if err!=nil{return nil,false,err}
 var data struct{Frames []researchFrame `json:"frames"`;Truncated bool `json:"truncated"`}
 if err=json.Unmarshal(raw,&data);err!=nil{return nil,false,err}
 points:=make([]researchPoint,0,len(data.Frames))
 for _,f:=range data.Frames{
 ts,err:=time.Parse(time.RFC3339Nano,f.Timestamp);if err!=nil{continue}
 b,err:=hex.DecodeString(f.Data);if err!=nil{continue}
 v,ok:=fn(f,b);if ok&&!math.IsNaN(v)&&!math.IsInf(v,0){points=append(points,researchPoint{ts,v})}
 }
 return points,data.Truncated,nil
 }
 a,at,err:=read(q,func(_ researchFrame,b []byte)(float64,bool){return h.decode(b)});if err!=nil{return out,err}
 b,bt,err:=read(ref,func(f researchFrame,b []byte)(float64,bool){return decode(parsedCANFrame{iface:f.Interface,canID:uint32(f.CANID),extended:f.Extended,dlc:f.DLC,data:b})});if err!=nil{return out,err}
 out.CandidateTruncated=at;out.ReferenceTruncated=bt
 out.Pairs,out.CandidateChanges,out.ReferenceChanges,out.Pearson=researchAlign(a,b)
 return out,nil
}
