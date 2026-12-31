package main

import (
 "context"
 "encoding/json"
 "errors"
 "io"
 "math"
 "net/http"
 "sort"
 "strconv"
 "strings"
 "time"
)

type researchModelOption struct{
 ID string `json:"id"`
 Name string `json:"name"`
 ContextLength int `json:"context_length"`
 Free bool `json:"free"`
}
type openRouterModel struct{
 ID string `json:"id"`
 Name string `json:"name"`
 ContextLength int `json:"context_length"`
 SupportedParameters []string `json:"supported_parameters"`
 Pricing map[string]string `json:"pricing"`
}

func researchOpenRouterModels(ctx context.Context,paid bool)([]researchModelOption,error){
 req,err:=http.NewRequestWithContext(ctx,http.MethodGet,"https://openrouter.ai/api/v1/models",nil);if err!=nil{return nil,err}
 // This catalogue is public. Never transmit credentials or vehicle data.
 client:=&http.Client{Timeout:3*time.Second,Transport:&http.Transport{DisableKeepAlives:true},CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
 res,err:=client.Do(req);if err!=nil{return nil,errors.New("Model catalogue unavailable")};defer res.Body.Close()
 if res.StatusCode!=http.StatusOK{return nil,errors.New("Model catalogue unavailable")}
 b,err:=io.ReadAll(io.LimitReader(res.Body,4*1024*1024+1));if err!=nil||len(b)>4*1024*1024{return nil,errors.New("Model catalogue exceeds limit")}
 var body struct{Data []openRouterModel `json:"data"`}
 if json.Unmarshal(b,&body)!=nil{return nil,errors.New("Invalid model catalogue")}
 return filterResearchModels(body.Data,paid),nil
}

func filterResearchModels(data []openRouterModel,paid bool)[]researchModelOption{
 out:=[]researchModelOption{};seen:=map[string]bool{}
 for _,m:=range data{
 if !validResearchModel(m.ID)||seen[m.ID]||m.ID=="openrouter/auto"||m.ID=="openrouter/free"||m.ContextLength<4096{continue}
 structured:=false
 for _,p:=range m.SupportedParameters{if p=="response_format"{structured=true;break}}
 if !structured{continue}
 // Unknown, negative or malformed prices are never treated as free.
 zero:=strings.HasSuffix(m.ID,":free")
 for _,k:=range []string{"prompt","completion"}{
 v,e:=strconv.ParseFloat(m.Pricing[k],64);if e!=nil||math.IsNaN(v)||math.IsInf(v,0)||v!=0{zero=false}
 }
 for _,raw:=range m.Pricing{v,e:=strconv.ParseFloat(raw,64);if e!=nil||v!=0{zero=false}}
 if !paid&&!zero{continue}
 name:=m.Name;if len(name)>160||name==""{name=m.ID}
 out=append(out,researchModelOption{m.ID,name,m.ContextLength,zero});seen[m.ID]=true
 }
 sort.Slice(out,func(i,j int)bool{if out[i].Free!=out[j].Free{return out[i].Free};return out[i].ID<out[j].ID})
 if len(out)>160{out=out[:160]}
 return out
}
