package main
import("context";"encoding/json")
func(r *researchService) cachedSearch(ctx context.Context,signal string,index int)([]technicalRepository,error){
 queries:=researchSearchOptions(signal);if index<0||index>=len(queries){return searchTechnicalRepositories(ctx,signal,index)}
 rows,err:=r.db.QueryContext(ctx,"SELECT o.signal,s.request,s.result FROM research_objective_steps s JOIN research_objectives o ON o.id=s.objective_id WHERE s.kind='search' AND s.state='completed' AND datetime(s.created_at)>datetime('now','-7 days') ORDER BY s.id DESC LIMIT 100")
 if err!=nil{return nil,err}
 for rows.Next(){var name,request,result string;if err=rows.Scan(&name,&request,&result);err!=nil{rows.Close();return nil,err};var d objectiveDecision;var repos []technicalRepository;q:=researchSearchOptions(name);if json.Unmarshal([]byte(request),&d)==nil&&d.QueryIndex>=0&&d.QueryIndex<len(q)&&q[d.QueryIndex]==queries[index]&&json.Unmarshal([]byte(result),&repos)==nil{rows.Close();return repos,nil}}
 err=rows.Err();rows.Close();if err!=nil{return nil,err};return searchTechnicalRepositories(ctx,signal,index)
}
func(r *researchService) sharedPublicResearch(ctx context.Context)([]map[string]string,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT DISTINCT kind,substr(result,1,1400) FROM research_objective_steps WHERE kind IN ('search','files','fetch') AND state='completed' ORDER BY id DESC LIMIT 6");if err!=nil{return nil,err};defer rows.Close()
 out:=[]map[string]string{};for rows.Next(){var k,v string;if err=rows.Scan(&k,&v);err!=nil{return nil,err};out=append(out,map[string]string{"kind":k,"result":v})};return out,rows.Err()
}
