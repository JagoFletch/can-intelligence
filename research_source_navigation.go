package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "strings"
)

type technicalFileList struct {
 Repository string `json:"repository"`
 Revision string `json:"revision"`
 Paths []string `json:"paths"`
 Truncated bool `json:"truncated"`
}
func(r *researchService) discoveredRepository(ctx context.Context,objective int64,name string)(technicalRepository,error){
 var empty technicalRepository
 parts:=strings.Split(name,"/")
 if len(parts)!=2||!validTechnicalSegment(parts[0])||!validTechnicalSegment(parts[1]){return empty,errors.New("invalid repository")}
 rows,err:=r.db.QueryContext(ctx,"SELECT result FROM research_objective_steps WHERE kind='search' AND state='completed' ORDER BY id DESC LIMIT 100")
 if err!=nil{return empty,err};defer rows.Close()
 for rows.Next(){var raw string;if err=rows.Scan(&raw);err!=nil{return empty,err};var repos []technicalRepository;if json.Unmarshal([]byte(raw),&repos)!=nil{continue};for _,v:=range repos{if v.Name==name{return v,nil}}}
 if err=rows.Err();err!=nil{return empty,err};return empty,errors.New("repository not returned by this investigation's search")
}
func(r *researchService) technicalFiles(ctx context.Context,objective int64,name string)(technicalFileList,error){
 out:=technicalFileList{Repository:name,Paths:[]string{}}
 repo,err:=r.discoveredRepository(ctx,objective,name);if err!=nil{return out,err}
 // Resolve HEAD through the fixed GitHub API; no user-controlled host.
 if repo.DefaultBranch==""{return out,errors.New("missing default branch")}
 cached,err:=r.db.QueryContext(ctx,"SELECT result FROM research_objective_steps WHERE kind='files' AND state='completed' AND datetime(created_at)>datetime('now','-7 days') ORDER BY id DESC LIMIT 100");if err!=nil{return out,err}
 for cached.Next(){var raw string;if err=cached.Scan(&raw);err!=nil{cached.Close();return out,err};var v technicalFileList;if json.Unmarshal([]byte(raw),&v)==nil&&v.Repository==name&&technicalRevision.MatchString(v.Revision){cached.Close();return v,nil}};err=cached.Err();cached.Close();if err!=nil{return out,err}
 raw,err:=technicalGet(ctx,"https://api.github.com/repos/"+name+"/commits?per_page=1",128*1024);if err!=nil{return out,err}
 var commits []struct{SHA string `json:"sha"`}
 if json.Unmarshal(raw,&commits)!=nil||len(commits)!=1||!technicalRevision.MatchString(commits[0].SHA){return out,errors.New("could not pin repository revision")}
 out.Revision=commits[0].SHA
 raw,err=technicalGet(ctx,"https://api.github.com/repos/"+name+"/git/trees/"+out.Revision+"?recursive=1",1024*1024);if err!=nil{return out,err}
 var tree struct{Truncated bool `json:"truncated"`;Tree []struct{Path string `json:"path"`;Type string `json:"type"`;Size int64 `json:"size"`} `json:"tree"`}
 if err=json.Unmarshal(raw,&tree);err!=nil{return out,err}
 out.Truncated=tree.Truncated
 for _,f:=range tree.Tree{
 if f.Type!="blob"||f.Size>128*1024||len(f.Path)>400{continue}
 lower:=strings.ToLower(f.Path)
 if !(strings.HasSuffix(lower,".dbc")||strings.HasSuffix(lower,".csv")||strings.HasSuffix(lower,".md")||strings.HasSuffix(lower,".txt")||strings.HasSuffix(lower,".py")||strings.HasSuffix(lower,".json")||strings.HasSuffix(lower,".c")||strings.HasSuffix(lower,".h")||strings.HasSuffix(lower,".cpp")||strings.HasSuffix(lower,".go")){continue}
 valid:=true;for _,p:=range strings.Split(f.Path,"/"){if !validTechnicalSegment(p){valid=false;break}}
 if !valid{continue}
 if len(out.Paths)>=60{out.Truncated=true;break};out.Paths=append(out.Paths,f.Path)
 }
 return out,nil
}
type retrievedSource struct{
 ID int64 `json:"source_id"`
 URL string `json:"url"`
 Revision string `json:"revision"`
 SHA256 string `json:"sha256"`
 Excerpt string `json:"excerpt"`
 Note string `json:"note"`
}
func(r *researchService) fetchObjectiveDocument(ctx context.Context,objective int64,name,revision,path string)(retrievedSource,error){
 var out retrievedSource
 if _,err:=r.discoveredRepository(ctx,objective,name);err!=nil{return out,err}
 rows,err:=r.db.QueryContext(ctx,"SELECT result FROM research_objective_steps WHERE kind='files' AND state='completed' ORDER BY id DESC LIMIT 100")
 if err!=nil{return out,err}
 found:=false
 for rows.Next(){var raw string;if err=rows.Scan(&raw);err!=nil{rows.Close();return out,err};var list technicalFileList;if json.Unmarshal([]byte(raw),&list)==nil&&list.Repository==name&&list.Revision==revision{for _,p:=range list.Paths{if p==path{found=true;break}}}}
 err=rows.Err();rows.Close();if err!=nil{return out,err};if !found{return out,errors.New("document must come from a pinned file list")}
 parts:=strings.Split(name,"/")
 target:="https://raw.githubusercontent.com/"+name+"/"+revision+"/"+path
 var doc technicalDocument;doc.URL=target;doc.Revision=revision
 err=r.db.QueryRowContext(ctx,"SELECT d.sha256,d.body,d.retrieved_at FROM research_source_documents d JOIN research_objective_sources s ON s.id=d.source_id WHERE s.url=? AND s.revision=? AND s.verification='retrieved' LIMIT 1",target,revision).Scan(&doc.SHA256,&doc.Text,&doc.RetrievedAt)
 if errors.Is(err,sql.ErrNoRows){doc,err=retrieveTechnicalDocument(ctx,parts[0],parts[1],revision,path)}
 if err!=nil{return out,err}
 // Keep the complete document locally. Retrieval verifies provenance, not
 // semantic correctness or vehicle compatibility.
 _,err=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_objective_sources(objective_id,url,revision,applicability,finding,verification)
 VALUES(?,?,?,'Compatibility not established',?,'retrieved')`,objective,doc.URL,doc.Revision,doc.SHA256)
 if err!=nil{return out,err}
 if err=r.db.QueryRowContext(ctx,"SELECT id FROM research_objective_sources WHERE objective_id=? AND url=? AND revision=? AND verification='retrieved'",objective,doc.URL,doc.Revision).Scan(&out.ID);err!=nil{return out,err}
 _,err=r.db.ExecContext(ctx,`INSERT OR IGNORE INTO research_source_documents(source_id,sha256,body,retrieved_at) VALUES(?,?,?,?)`,out.ID,doc.SHA256,doc.Text,doc.RetrievedAt)
 if err!=nil{return out,err}
 out.URL=doc.URL;out.Revision=doc.Revision;out.SHA256=doc.SHA256
 out.Note="Retrieved public source. Applicability and interpretation remain unverified."
 // Provide a short initial excerpt; targeted document searches can follow.
 excerpt:=[]rune(doc.Text);if len(excerpt)>1500{excerpt=excerpt[:1500]};out.Excerpt=string(excerpt)
 return out,nil
}
func(r *researchService) documentMatches(ctx context.Context,objective,source int64,term string)(map[string]any,error){
 term=strings.TrimSpace(term)
 if len(term)<3||len(term)>80||strings.ContainsAny(term,"\r\n"){return nil,errors.New("invalid document search term")}
 var body string
 err:=r.db.QueryRowContext(ctx,`SELECT d.body FROM research_source_documents d JOIN research_objective_sources s ON s.id=d.source_id WHERE s.id=? AND s.objective_id=?`,source,objective).Scan(&body)
 if err!=nil{return nil,err}
 lines:=strings.Split(body,"\n");matches:=[]map[string]any{}
 for i,line:=range lines{
 if !strings.Contains(strings.ToLower(line),strings.ToLower(term)){continue}
 start:=i-1;if start<0{start=0};end:=i+2;if end>len(lines){end=len(lines)}
 excerpt:=[]rune(strings.Join(lines[start:end],"\n"));if len(excerpt)>500{excerpt=excerpt[:500]}
 matches=append(matches,map[string]any{"line":i+1,"excerpt":string(excerpt)})
 if len(matches)>=4{break}
 }
 return map[string]any{"source_id":source,"matches":matches,"note":"Selected public source excerpts; compatibility remains unverified."},nil
}
