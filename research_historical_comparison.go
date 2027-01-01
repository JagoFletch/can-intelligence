package main

import (
 "context"
 "crypto/sha256"
 "database/sql"
 "encoding/json"
 "fmt"
 "math"
 "sort"
 "time"
)

const historicalComparisonID="electrical-load-20261231-v1"
var electricalEvidenceIDs=[]string{"load-base","load-lights","load-blower","load-recovery"}

// Only evaluate explicitly labelled stages. Results describe associations,
// not the physical meaning of a CAN signal. No driving or transmission.
type historicalCandidate struct{
 Condition string `json:"condition"`
 Interface string `json:"interface"`
 CANID uint32 `json:"can_id"`
 DLC int `json:"dlc"`
 Field string `json:"field"`
 StageMeans [4]float64 `json:"stage_means"`
 Frames [4]uint64 `json:"frames"`
 Score float64 `json:"score"`
}
type historicalComparison struct{
 State string `json:"state"`
 Description string `json:"description"`
 StageNames []string `json:"stage_names"`
 Candidates []historicalCandidate `json:"candidates"`
}
func initHistoricalComparison(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_historical_comparisons(
 id TEXT PRIMARY KEY,input_digest TEXT NOT NULL,result TEXT NOT NULL,
 updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`)
 return err
}
func candidateAssociation(values [4]float64,condition string)(float64,bool){
 // A lights association survives the blower stage and reverses on recovery.
 // A blower association differs from all three other stages. Score relative
 // to effect size, not as a probability of identification.
 var effect,noise float64
 if condition=="headlight-associated"{
  effect=math.Abs((values[1]+values[2]-values[0]-values[3])/2)
  noise=math.Max(math.Abs(values[0]-values[3]),math.Abs(values[1]-values[2]))
 }else{
  off:=(values[0]+values[1]+values[3])/3
  effect=math.Abs(values[2]-off)
  noise=math.Max(math.Abs(values[0]-off),math.Max(math.Abs(values[1]-off),math.Abs(values[3]-off)))
 }
 if effect<0.01||noise>effect*0.2{return 0,false}
 return 1-noise/effect,true
}
func compareElectricalStages(stages [4]map[string]*evidenceProfile)[]historicalCandidate{
 out:=[]historicalCandidate{}
 for key,p:=range stages[0]{
  if p==nil||p.DLC<1||p.DLC>8{continue}
  // Do not expose GPS payload-derived values or odometer fields as
  // electrical-load candidates. Other unknown fields remain local.
  if p.CANID==0x465||p.CANID==0x466||p.CANID==0x467||p.CANID==0x342||p.CANID==0x294||p.CANID==0x3AB{continue}
  var ps [4]*evidenceProfile;var frames [4]uint64;valid:=true
  for j:=range stages{ps[j]=stages[j][key];if ps[j]==nil||ps[j].Count<20||ps[j].DLC!=p.DLC{valid=false;break};frames[j]=ps[j].Count}
  if !valid{continue}
  add:=func(field string,values [4]float64,minEffect float64){
   low,high:=values[0],values[0];for _,v:=range values{low=math.Min(low,v);high=math.Max(high,v)}
   if high-low<minEffect{return}
   for _,condition:=range []string{"headlight-associated","blower-associated"}{
    score,ok:=candidateAssociation(values,condition);if !ok{continue}
    out=append(out,historicalCandidate{Condition:condition,Interface:p.Interface,CANID:p.CANID,DLC:p.DLC,Field:field,StageMeans:values,Frames:frames,Score:score})
   }
  }
  for i:=0;i<p.DLC;i++{
   var values [4]float64
   for j:=range ps{values[j]=float64(ps[j].Bytes[i].Sum)/float64(ps[j].Count)}
   add(fmt.Sprintf("B%d U8",i+1),values,2)
   for bit:=0;bit<8;bit++{
    for j:=range ps{values[j]=float64(ps[j].Bytes[i].Ones[bit])/float64(ps[j].Count)}
    add(fmt.Sprintf("B%d mask 0x%02X",i+1,1<<uint(bit)),values,0.75)
   }
   if i+1<p.DLC{
    for j:=range ps{values[j]=float64(ps[j].PairBE[i])/float64(ps[j].Count)}
    add(fmt.Sprintf("B%d-%d U16BE",i+1,i+2),values,16)
    for j:=range ps{values[j]=float64(ps[j].PairLE[i])/float64(ps[j].Count)}
    add(fmt.Sprintf("B%d-%d U16LE",i+1,i+2),values,16)
   }
  }
 }
 sort.Slice(out,func(i,j int)bool{
  a,b:=out[i],out[j];if a.Score!=b.Score{return a.Score>b.Score};if a.Interface!=b.Interface{return a.Interface<b.Interface};if a.CANID!=b.CANID{return a.CANID<b.CANID};if a.Field!=b.Field{return a.Field<b.Field};return a.Condition<b.Condition
 })
 // Retain both conditions even if one produces many overlapping candidates.
 limited:=[]historicalCandidate{};counts:=map[string]int{}
 for _,c:=range out{if counts[c.Condition]>=20{continue};counts[c.Condition]++;limited=append(limited,c)}
 return limited
}
func(r *researchService) historicalComparisonStep(parent context.Context)error{
 ctx,cancel:=context.WithTimeout(parent,1200*time.Millisecond);defer cancel()
 var stages [4]map[string]*evidenceProfile
 var raws [4]string
 for i,id:=range electricalEvidenceIDs{
  var state string;var skipped,frames int64
  if err:=r.db.QueryRowContext(ctx,"SELECT state,profiles,frames,skipped FROM research_evidence_files WHERE id=?",id).Scan(&state,&raws[i],&frames,&skipped);err!=nil{return err}
  if state!="indexed"||frames==0||skipped>frames/20{return nil}
 }
 h:=sha256.New();for _,raw:=range raws{fmt.Fprintf(h,"%d:",len(raw));h.Write([]byte(raw))}
 digest:=fmt.Sprintf("%x",h.Sum(nil))
 var exists int;if err:=r.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM research_historical_comparisons WHERE id=? AND input_digest=?",historicalComparisonID,digest).Scan(&exists);err!=nil{return err};if exists>0{return nil}
 for i,raw:=range raws{if err:=json.Unmarshal([]byte(raw),&stages[i]);err!=nil{return err}}
 result:=historicalComparison{State:"compared",Description:"Condition-associated fields, not verified signal identities. Values are stage means or bit occupancy, not medians. Overlapping fields are not independent evidence.",StageNames:[]string{"Baseline","Headlights","Headlights and blower","Recovery"},Candidates:compareElectricalStages(stages)}
 if err:=ctx.Err();err!=nil{return err}
 b,err:=json.Marshal(result);if err!=nil{return err}
 _,err=r.db.ExecContext(ctx,"INSERT INTO research_historical_comparisons(id,input_digest,result) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET input_digest=excluded.input_digest,result=excluded.result,updated_at=CURRENT_TIMESTAMP",historicalComparisonID,digest,string(b))
 return err
}
func(r *researchService) historicalComparison(ctx context.Context)(historicalComparison,error){
 out:=historicalComparison{State:"waiting",Description:"Waiting for all four electrical-load recordings to be indexed with sufficient coverage.",StageNames:[]string{"Baseline","Headlights","Headlights and blower","Recovery"},Candidates:[]historicalCandidate{}}
 var raw string
 err:=r.db.QueryRowContext(ctx,"SELECT result FROM research_historical_comparisons WHERE id=?",historicalComparisonID).Scan(&raw)
 if err==sql.ErrNoRows{return out,nil};if err!=nil{return out,err}
 // Withhold old results if a source is currently being reindexed.
 for _,id:=range electricalEvidenceIDs{var state string;if err=r.db.QueryRowContext(ctx,"SELECT state FROM research_evidence_files WHERE id=?",id).Scan(&state);err!=nil{return out,err};if state!="indexed"{return out,nil}}
 err=json.Unmarshal([]byte(raw),&out);return out,err
}
