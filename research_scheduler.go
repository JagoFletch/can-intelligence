package main

import (
 "context"
 "database/sql"
 "sort"
)

type objectiveProgress struct {
 Steps int `json:"steps"`
 Attempts int `json:"attempts"`
 Sources int `json:"sources"`
 Hypotheses int `json:"hypotheses"`
 Tested int `json:"tested"`
 Supporting int `json:"supporting_windows"`
 Contradictory int `json:"contradictory_windows"`
 Stage string `json:"stage"`
 Runnable bool `json:"runnable"`
 Blocked string `json:"blocked,omitempty"`
 Score int `json:"score"`
 Rank int `json:"rank"`
}
func(r *researchService) scheduleObjectives(ctx context.Context,items []investigationObjective,selected int64)error{
 // Bounded objective catalogue, indexed step lookup, no reads of raw CAN.
 for i:=range items{
  o:=&items[i];p:=&o.Progress
  var recent,failures int
  err:=r.db.QueryRowContext(ctx,`SELECT
  (SELECT COUNT(*) FROM research_objective_steps WHERE objective_id=?),
  (SELECT COUNT(*) FROM research_objective_steps WHERE objective_id=? AND state='completed'),
  (SELECT COUNT(*) FROM research_objective_sources WHERE objective_id=? AND verification='retrieved'),
  (SELECT COUNT(*) FROM research_objective_hypotheses WHERE objective_id=? AND state NOT IN ('rejected','disputed')),
  (SELECT COUNT(DISTINCT h.id) FROM research_objective_hypotheses h JOIN research_hypothesis_assessment_windows w ON w.hypothesis_id=h.id WHERE h.objective_id=? AND h.state NOT IN ('rejected','disputed')),
  (SELECT COUNT(*) FROM research_hypothesis_assessment_windows w JOIN research_objective_hypotheses h ON h.id=w.hypothesis_id WHERE h.objective_id=? AND w.classification='supporting' AND h.state NOT IN ('rejected','disputed')),
  (SELECT COUNT(*) FROM research_hypothesis_assessment_windows w JOIN research_objective_hypotheses h ON h.id=w.hypothesis_id WHERE h.objective_id=? AND w.classification='contradictory'),
  (SELECT COUNT(*) FROM research_objective_steps WHERE objective_id=? AND kind NOT IN ('provider_unavailable','provider_retry') AND NOT (kind='decision' AND (result LIKE 'Provider %' OR result LIKE 'All approved models%')) AND datetime(created_at)>datetime('now','-10 minutes')),
  (SELECT COUNT(*) FROM (SELECT state,created_at FROM research_objective_steps WHERE objective_id=? AND kind NOT IN ('provider_unavailable','provider_retry') AND NOT (kind='decision' AND (result LIKE 'Provider %' OR result LIKE 'All approved models%')) ORDER BY id DESC LIMIT 2) WHERE state IN ('failed','interrupted') AND datetime(created_at)>datetime('now','-30 minutes'))`,o.ID,o.ID,o.ID,o.ID,o.ID,o.ID,o.ID,o.ID,o.ID).Scan(&p.Attempts,&p.Steps,&p.Sources,&p.Hypotheses,&p.Tested,&p.Supporting,&p.Contradictory,&recent,&failures)
  if err!=nil{return err}
  p.Score=o.Priority-recent*10
  p.Stage="Not started"
  if p.Attempts>0{p.Stage="Finding evidence"}
  if p.Sources>0{p.Stage="Sources found"}
  if p.Hypotheses>0{p.Stage="Candidate found"}
  if p.Tested>0{p.Stage="Candidate tested"}
  if p.Supporting>0{p.Stage="Supporting evidence"}
  switch o.State{
  case "validated":p.Stage="Confirmed";p.Blocked="Confirmed"
  case "rejected":p.Stage="Rejected";p.Blocked="Rejected"
  case "waiting_user":p.Blocked="Awaiting your answer"
  case "parked","candidate":p.Blocked="Deferred; select to resume"
  case "queued","researching","testing":
   if failures>=2{p.Blocked="Retry cooldown"}else{p.Runnable=true}
  default:p.Blocked="Unavailable"
  }
 }
 sort.SliceStable(items,func(i,j int)bool{
  a,b:=items[i],items[j]
  if (a.ID==selected)!=(b.ID==selected){return a.ID==selected}
  if a.Progress.Runnable!=b.Progress.Runnable{return a.Progress.Runnable}
  if a.Progress.Score!=b.Progress.Score{return a.Progress.Score>b.Progress.Score}
  return a.ID<b.ID
 })
 rank:=0
 for i:=range items{if items[i].ID!=selected&&items[i].Progress.Runnable{rank++;items[i].Progress.Rank=rank}}
 return nil
}
func(r *researchService) nextScheduledObjective(ctx context.Context)(investigationObjective,error){
 items,err:=r.objectives(ctx);if err!=nil{return investigationObjective{},err}
 var selected int64
 if err=r.db.QueryRowContext(ctx,"SELECT objective_id FROM research_selection WHERE id=1").Scan(&selected);err!=nil{return investigationObjective{},err}
 if err=r.scheduleObjectives(ctx,items,selected);err!=nil{return investigationObjective{},err}
 for _,o:=range items{if o.Progress.Runnable{return o,nil}}
 return investigationObjective{},sql.ErrNoRows
}
