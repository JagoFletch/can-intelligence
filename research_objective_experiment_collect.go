package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "time"
)

type objectivePhase struct {
 Label string `json:"label"`
 Samples int `json:"samples"`
 Changes int `json:"changes"`
 InRange int `json:"in_range"`
 Truncated bool `json:"truncated"`
}
func(r *researchService) collectObjectiveExperiment(parent context.Context,objective,hypothesis int64,definition,template string,edges [4]int64)(string,error){
 var h passiveHypothesis
 if err:=json.Unmarshal([]byte(definition),&h);err!=nil{return "",err}
 if err:=h.validate();err!=nil{return "",err}
 ctx,cancel:=context.WithTimeout(parent,5*time.Second);defer cancel()
 var capture int64
 phases:=make([]objectivePhase,0,3)
 for i:=0;i<3;i++{
 a,b:=edges[i],edges[i+1]
 if a<0||b<=a||b-a>100000{return "",errors.New("missing or excessive experiment window")}
 phase:=objectivePhase{Label:[]string{"baseline","action","settle"}[i]}
 rows,err:=r.source.QueryContext(ctx,`SELECT capture_id,data FROM can_frames NOT INDEXED
 WHERE id>? AND id<=? AND interface=? AND can_id=? AND is_extended=? AND dlc=?
 AND is_remote=0 AND is_error=0 AND length(data)>=dlc ORDER BY id LIMIT 513`,a,b,h.Interface,h.CANID,h.Extended,h.DLC)
 if err!=nil{return "",err}
 var prev float64
 for rows.Next(){
 var id sql.NullInt64;var data []byte
 if err=rows.Scan(&id,&data);err!=nil{rows.Close();return "",err}
 if !id.Valid||id.Int64<=0||(capture!=0&&capture!=id.Int64){rows.Close();return "",errors.New("capture identity changed")}
 capture=id.Int64
 if phase.Samples==512{phase.Truncated=true;break}
 value,ok:=h.decode(data[:h.DLC]);if !ok{rows.Close();return "",errors.New("invalid candidate decode")}
 if phase.Samples>0&&value!=prev{phase.Changes++};prev=value
 phase.Samples++
 if value>=h.ExpectedMin&&value<=h.ExpectedMax{phase.InRange++}
 }
 err=rows.Err();rows.Close();if err!=nil{return "",err}
 if phase.Samples<2{return "",errors.New("insufficient decoded samples")}
 phases=append(phases,phase)
 }
 // No actual values, absolute timestamps or raw payloads leave this collector.
 payload,err:=json.Marshal(map[string]any{"objective_id":objective,"hypothesis_id":hypothesis,"template":template,"phases":phases,"note":"User-labelled phases; sampled range fit and changes only. Not independent calibration or proof of identity."})
 return string(payload),err
}
