package main

import (
 "context"
 "encoding/json"
 "errors"
 "io"
 "net/http"
 "net/url"
 "sort"
 "time"
)

type investigationCatalogue struct {
 Profiles []catalogueSummary `json:"profiles"`
 TotalProfiles int `json:"total_profiles"`
 Observations uint64 `json:"observations"`
 Dropped uint64 `json:"dropped"`
 Uncatalogued uint64 `json:"uncatalogued"`
}
func(r *researchService) catalogueEvidence(parent context.Context,bus,mode string)(investigationCatalogue,error){
 var result investigationCatalogue
 if bus!=""&&catalogueBus(bus)<0{return result,errors.New("Invalid catalogue bus")}
 if mode!="rare"&&mode!="variable"{return result,errors.New("Invalid catalogue mode")}
 ctx,cancel:=context.WithTimeout(parent,1500*time.Millisecond);defer cancel()
 q:=url.Values{"bus":[]string{bus},"mode":[]string{mode}}
 req,err:=http.NewRequestWithContext(ctx,http.MethodGet,"http://127.0.0.1:8090/api/research/catalogue?"+q.Encode(),nil)
 if err!=nil{return result,err}
 res,err:=researchHealthClient.Do(req);if err!=nil{return result,errors.New("Catalogue temporarily unavailable")};defer res.Body.Close()
 if res.StatusCode!=200{return result,errors.New("Catalogue temporarily unavailable")}
 data,err:=io.ReadAll(io.LimitReader(res.Body,128*1024+1))
 if err!=nil||len(data)>128*1024||json.Unmarshal(data,&result)!=nil{return result,errors.New("Invalid catalogue summary")}
 if len(result.Profiles)>4{result.Profiles=result.Profiles[:4]}
 for i:=range result.Profiles{
 p:=&result.Profiles[i]
 sort.SliceStable(p.ActiveBits,func(i,j int)bool{a,b:=p.ActiveBits[i],p.ActiveBits[j];if mode=="rare"{return a.CompletedHigh>b.CompletedHigh};return a.Changes>b.Changes})
 if len(p.ActiveBits)>8{p.ActiveBits=p.ActiveBits[:8]}
 }
 return result,nil
}
