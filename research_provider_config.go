package main

import (
 "errors"
 "os"
 "strconv"
 "strings"
)

type researchProviderConfig struct{
 Provider string
 Model string
 Key string
 Paid bool
 DailyLimit int
}

func loadResearchProviderConfig()(researchProviderConfig,error){
 c:=researchProviderConfig{
 Provider:strings.TrimSpace(os.Getenv("CAN_RESEARCH_PROVIDER")),
 Model:strings.TrimSpace(os.Getenv("CAN_RESEARCH_MODEL")),
 Key:strings.TrimSpace(os.Getenv("CAN_RESEARCH_KEY")),
 Paid:os.Getenv("CAN_RESEARCH_ALLOW_PAID")=="true",
 DailyLimit:10,
 }
 if c.Provider==""{c.Provider="openrouter"}
 if v:=os.Getenv("CAN_RESEARCH_DAILY_LIMIT");v!=""{
 n,e:=strconv.Atoi(v);if e!=nil||n<1||n>100{return c,errors.New("Invalid daily request limit")};c.DailyLimit=n
 }
 if c.Provider=="openrouter"&&!c.Paid&&c.DailyLimit>10{return c,errors.New("Free research limit must not exceed 10")}
 if c.Key==""||len(c.Key)>2048||!validResearchModel(c.Model){return c,errors.New("Provider credentials or model missing or invalid")}
 switch c.Provider{
 case "openrouter":
 if !c.Paid&&!strings.HasSuffix(c.Model,":free"){return c,errors.New("Paid model requires explicit authorisation")}
 if c.Model=="openrouter/auto"||c.Model=="openrouter/free"{return c,errors.New("Select an explicit model")}
 case "openai","anthropic":
 if !c.Paid{return c,errors.New("Direct API requires explicit paid authorisation")}
 default:return c,errors.New("Unsupported AI provider")
 }
 return c,nil
}
func validResearchModel(model string)bool{
 if len(model)==0||len(model)>160{return false}
 for _,c:=range model{if !(c>='a'&&c<='z'||c>='A'&&c<='Z'||c>='0'&&c<='9'||strings.ContainsRune("-_.:/~",c)){return false}}
 return true
}
type researchProviderSettings struct{
 Provider string `json:"provider"`
 Model string `json:"model"`
 Paid bool `json:"paid_authorised"`
 DailyLimit int `json:"daily_limit"`
 Configured bool `json:"configured"`
 Note string `json:"note"`
}
func researchProviderPublicSettings()researchProviderSettings{
 c,err:=loadResearchProviderConfig()
 s:=researchProviderSettings{Provider:c.Provider,Model:c.Model,Paid:c.Paid,DailyLimit:c.DailyLimit,Configured:err==nil}
 if !validResearchModel(s.Model){s.Model=""}
 if s.Provider!="openrouter"&&s.Provider!="openai"&&s.Provider!="anthropic"{s.Provider="unconfigured"}
 if err!=nil{s.Note=err.Error()}
 return s
}
