package main

import (
 "context"
 "crypto/sha256"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "net/http"
 "net/url"
 "regexp"
 "strings"
 "time"
)

// Public technical research only. No VIN, captures, location, mileage,
// credentials, model-generated URLs or arbitrary network requests.
var objectiveSearchQueries=map[string][]string{
 "Battery voltage":{"Ford Transit CAN bus DBC","Ford CAN battery voltage decoder"},
 "DPF regeneration":{"Ford Transit DPF UDS diagnostics","Ford diesel FORScan PID"},
 "Cruise control":{"Ford Transit CAN bus DBC","Ford CAN cruise control decoder"},
}
// Generated opportunities can use generic, fixed public vehicle research
// searches. Never send model-generated names or private data as search terms.
func researchSearchOptions(signal string)[]string{
 if queries:=objectiveSearchQueries[signal];len(queries)>0{return queries}
 return []string{"Ford Transit CAN bus DBC","Ford Transit CAN signal reverse engineering","Ford Transit FORScan PID"}
}
type technicalRepository struct {
 Name string `json:"full_name"`
 URL string `json:"html_url"`
 Description string `json:"description"`
 DefaultBranch string `json:"default_branch"`
}
var technicalHTTP=&http.Client{
 Timeout:8*time.Second,
 CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse},
 Transport:&http.Transport{DisableKeepAlives:true},
}
func technicalGet(ctx context.Context,target string,limit int64)([]byte,error){
 req,err:=http.NewRequestWithContext(ctx,http.MethodGet,target,nil);if err!=nil{return nil,err}
 req.Header.Set("User-Agent","CAN-Intelligence-Research")
 req.Header.Set("Accept","application/vnd.github+json")
 res,err:=technicalHTTP.Do(req);if err!=nil{return nil,err};defer res.Body.Close()
 if res.StatusCode!=200{return nil,fmt.Errorf("technical source HTTP %d",res.StatusCode)}
 b,err:=io.ReadAll(io.LimitReader(res.Body,limit+1));if err!=nil{return nil,err}
 if int64(len(b))>limit{return nil,errors.New("technical source exceeds size limit")}
 return b,nil
}
func searchTechnicalRepositories(ctx context.Context,signal string,queryIndex int)([]technicalRepository,error){
 queries:=researchSearchOptions(signal)
 if queryIndex<0||queryIndex>=len(queries){return nil,errors.New("unsupported technical search")}
 // Search terms are fixed public vehicle-domain text, never local data.
 target:="https://api.github.com/search/repositories?per_page=5&q="+url.QueryEscape(queries[queryIndex])
 raw,err:=technicalGet(ctx,target,256*1024);if err!=nil{return nil,err}
 var result struct{Items []technicalRepository `json:"items"`}
 if err=json.Unmarshal(raw,&result);err!=nil{return nil,err}
 if len(result.Items)>5{result.Items=result.Items[:5]}
 return result.Items,nil
}
var technicalSegment=regexp.MustCompile("^[A-Za-z0-9_.-]{1,100}$")
var technicalRevision=regexp.MustCompile("^[a-fA-F0-9]{40}$")
type technicalDocument struct{
 URL string `json:"url"`
 Revision string `json:"revision"`
 SHA256 string `json:"sha256"`
 Text string `json:"text"`
 RetrievedAt string `json:"retrieved_at"`
}
func validTechnicalSegment(v string)bool{return technicalSegment.MatchString(v)&&v!="."&&v!=".."}
func retrieveTechnicalDocument(ctx context.Context,owner,repo,revision,path string)(technicalDocument,error){
 var doc technicalDocument
 if !validTechnicalSegment(owner)||!validTechnicalSegment(repo)||!technicalRevision.MatchString(revision)||len(path)>400{return doc,errors.New("invalid public repository reference")}
 for _,p:=range strings.Split(path,"/"){if !validTechnicalSegment(p){return doc,errors.New("invalid document path")}}
 lower:=strings.ToLower(path)
 permitted:=false
 for _,suffix:=range []string{".dbc",".md",".txt",".csv",".json",".py",".c",".h",".cpp",".go"}{if strings.HasSuffix(lower,suffix){permitted=true}}
 if !permitted{return doc,errors.New("unsupported technical file type")}
 // Immutable commit and fixed HTTPS host. Never follow remote redirects.
 target:="https://raw.githubusercontent.com/"+owner+"/"+repo+"/"+revision+"/"+path
 raw,err:=technicalGet(ctx,target,128*1024);if err!=nil{return doc,err}
 if strings.ContainsRune(string(raw),0){return doc,errors.New("binary document rejected")}
 digest:=sha256.Sum256(raw)
 return technicalDocument{URL:target,Revision:revision,SHA256:hex.EncodeToString(digest[:]),Text:string(raw),RetrievedAt:time.Now().UTC().Format(time.RFC3339)},nil
}
