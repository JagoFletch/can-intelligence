package main

import (
 "context"
 "encoding/hex"
 "encoding/json"
 "errors"
)

type hypothesisComparison struct {
 Results []hypothesisStatistics `json:"results"`
 Note string `json:"note"`
}
func(r *researchService) compareHypotheses(ctx context.Context,objective int64,ids []int64,q investigationQuery)(hypothesisComparison,error){
 out:=hypothesisComparison{Results:[]hypothesisStatistics{},Note:"Identical sample window for all candidates. Range fit and variation are not independent validation; do not rank by range alone."}
 if len(ids)<2||len(ids)>4{return out,errors.New("select two to four hypotheses")}
 definitions:=make([]passiveHypothesis,0,len(ids))
 seen:=map[int64]bool{}
 for _,id:=range ids{
 if seen[id]{return out,errors.New("duplicate hypothesis")};seen[id]=true
 h,err:=r.scriptHypothesis(ctx,objective,id,q);if err!=nil{return out,err}
 definitions=append(definitions,h)
 }
 raw,err:=r.targetedEvidence(ctx,q);if err!=nil{return out,err}
 var data struct{Frames []researchFrame `json:"frames"`;Truncated bool `json:"truncated"`}
 if err=json.Unmarshal(raw,&data);err!=nil{return out,err}
 for i,h:=range definitions{
 s:=hypothesisStatistics{HypothesisID:ids[i],CaptureID:q.CaptureID,FirstFrame:q.FirstFrame,LastFrame:q.LastFrame,MatchingFrames:len(data.Frames),Truncated:data.Truncated,Note:out.Note}
 var previous float64
 for _,f:=range data.Frames{
 b,err:=hex.DecodeString(f.Data);if err!=nil{continue}
 v,ok:=h.decode(b);if !ok{continue}
 if s.Decoded>0&&previous!=v{s.Changes++};previous=v;s.Decoded++
 if v>=h.ExpectedMin&&v<=h.ExpectedMax{s.InRange++}
 }
 out.Results=append(out.Results,s)
 }
 return out,nil
}
