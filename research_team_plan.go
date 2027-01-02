package main

import (
 "context"
 "encoding/json"
 "errors"
 "strings"
)

type researchTeamBrief struct{
 Mission string `json:"mission"`
 Milestone string `json:"next_milestone"`
 StopCondition string `json:"success_condition"`
 RecentTests []map[string]string `json:"recent_evidence_tests"`
 ExhaustedDocuments []int64 `json:"exhausted_document_ids"`
 PreviousActions []map[string]string `json:"previous_attempts"`
}
func(r *researchService) teamBrief(ctx context.Context,o investigationObjective,h []hypothesisRecord,a []hypothesisAssessment)(researchTeamBrief,error){
 b:=researchTeamBrief{Mission:"Discover reliable passive vehicle signals for selectable live widgets. Prefer foundational signals and independent reference measurements. Never transmit CAN or interfere with core capture/fuel work.",StopCondition:"Independent reproducible evidence supports a specific decoder; range agreement alone is not validation.",Milestone:"Find one vehicle-applicable, source-linked falsifiable candidate.",RecentTests:[]map[string]string{},ExhaustedDocuments:[]int64{},PreviousActions:[]map[string]string{}}
 if len(h)>0{b.Milestone="Test existing candidates in distinct recordings; distinguish alternatives before seeking more sources."}
 for _,v:=range a{if v.State!="disputed"&&v.State!="rejected"&&v.Supporting>0{b.Milestone="Seek an independent reference or discriminating controlled experiment; do not repeat range checks indefinitely.";break}}
 rows,err:=r.db.QueryContext(ctx,`SELECT kind,substr(request,1,1000),substr(result,1,1200),state FROM research_objective_steps WHERE objective_id=? AND kind IN ('sample','compare','correlate','diagnostic_correlate','experiment','hypothesis','ask') AND state='completed' ORDER BY id DESC LIMIT 12`,o.ID)
 if err!=nil{return b,err}
 for rows.Next(){var k,q,v,s string;if err=rows.Scan(&k,&q,&v,&s);err!=nil{rows.Close();return b,err};b.RecentTests=append(b.RecentTests,map[string]string{"kind":k,"request":q,"result":v,"state":s})};err=rows.Err();rows.Close();if err!=nil{return b,err}
 rows,err=r.db.QueryContext(ctx,`SELECT kind,substr(request,1,1000),substr(result,1,500),state FROM research_objective_steps WHERE objective_id=? AND kind IN ('find','files','fetch','search','evidence_field','decision') AND state IN ('completed','no_evidence','failed') ORDER BY id DESC LIMIT 24`,o.ID)
 if err!=nil{return b,err}
 for rows.Next(){var k,q,v,s string;if err=rows.Scan(&k,&q,&v,&s);err!=nil{rows.Close();return b,err};b.PreviousActions=append(b.PreviousActions,map[string]string{"kind":k,"request":q,"result":v,"state":s})};err=rows.Err();rows.Close();if err!=nil{return b,err}
 rows,err=r.db.QueryContext(ctx,`SELECT CAST(json_extract(request,'$.source_id') AS INTEGER) FROM research_objective_steps WHERE objective_id=? AND kind='find' AND state IN ('completed','no_evidence') AND json_valid(request) AND json_valid(result) AND json_type(result,'$.matches')='array' AND json_array_length(result,'$.matches')=0 GROUP BY json_extract(request,'$.source_id') HAVING COUNT(DISTINCT lower(trim(json_extract(request,'$.term'))))>=3 LIMIT 30`,o.ID)
 if err!=nil{return b,err};defer rows.Close()
 for rows.Next(){var id int64;if err=rows.Scan(&id);err!=nil{return b,err};if id>0{b.ExhaustedDocuments=append(b.ExhaustedDocuments,id)}}
 return b,rows.Err()
}
func(r *researchService) checkTeamDecision(ctx context.Context,objective int64,d objectiveDecision,b researchTeamBrief)error{
 if d.Action=="find"{for _,id:=range b.ExhaustedDocuments{if id==d.SourceID{return errors.New("Document search exhausted for this investigation; choose another evidence source")}}}
 if d.Action=="evidence_field"{var state string;if err:=r.db.QueryRowContext(ctx,"SELECT state FROM research_evidence_files WHERE id=?",d.EvidenceID).Scan(&state);err!=nil||state!="indexed"{return errors.New("Recording not indexed; use available evidence instead")}}
 return nil
}
// Empty broker results are honest negative evidence, not API errors or progress.
// Preserve the structured result for future models to learn from.
func researchHasNoEvidence(kind string,output any)bool{
 raw,err:=json.Marshal(output);if err!=nil{return false}
 if kind=="find"{var v struct{Matches []json.RawMessage};return json.Unmarshal(raw,&v)==nil&&len(v.Matches)==0}
 if kind=="files"{var v struct{Paths []string};return json.Unmarshal(raw,&v)==nil&&len(v.Paths)==0}
 if kind=="search"||kind=="evidence_field"||kind=="captures"{var v []json.RawMessage;return json.Unmarshal(raw,&v)==nil&&len(v)==0}
 if kind=="sample"{var v hypothesisStatistics;return json.Unmarshal(raw,&v)==nil&&v.Decoded==0}
 return strings.TrimSpace(string(raw))=="null"
}
