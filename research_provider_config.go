package main

import (
 "errors"
 "io"
 "path/filepath"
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
 DailyBudgetPence int64
 MonthlyBudgetPence int64
 ReservePence int64
}

func loadResearchProviderConfig()(researchProviderConfig,error){
 c:=researchProviderConfig{
 Provider:strings.TrimSpace(os.Getenv("CAN_RESEARCH_PROVIDER")),
 Model:strings.TrimSpace(os.Getenv("CAN_RESEARCH_MODEL")),
 Key:strings.TrimSpace(os.Getenv("CAN_RESEARCH_KEY")),
 Paid:os.Getenv("CAN_RESEARCH_ALLOW_PAID")=="true",
 DailyLimit:0,
 }
 if c.Provider==""{c.Provider="openrouter"}
 if c.Paid{c.DailyLimit=10}
 if v:=os.Getenv("CAN_RESEARCH_DAILY_LIMIT");v!=""{
 n,e:=strconv.Atoi(v);if e!=nil||n<0||n>100{return c,errors.New("Invalid daily request limit")};c.DailyLimit=n
 }
 for name,target:=range map[string]*int64{"CAN_RESEARCH_DAILY_BUDGET_PENCE":&c.DailyBudgetPence,"CAN_RESEARCH_MONTHLY_BUDGET_PENCE":&c.MonthlyBudgetPence,"CAN_RESEARCH_RESERVE_PENCE":&c.ReservePence}{if v:=os.Getenv(name);v!=""{n,e:=strconv.ParseInt(v,10,64);if e!=nil{return c,errors.New("Invalid GBP budget")};*target=n}}
 if path:=researchProviderConfigPath();path!=""{if saved,err:=readResearchProviderConfig(path);err==nil{return saved,validateResearchProviderConfig(saved)}else if !os.IsNotExist(err){return researchProviderConfig{},errors.New("Saved provider configuration unavailable")}}
 return c,validateResearchProviderConfig(c)
}

func validateResearchProviderConfig(c researchProviderConfig)error{
 if c.DailyBudgetPence<0||c.DailyBudgetPence>10000000||c.MonthlyBudgetPence<0||c.MonthlyBudgetPence>10000000||c.ReservePence<0||c.ReservePence>10000000{return errors.New("Invalid GBP budget")}
 if researchPaidCall(c.Provider,c.Model)&&c.Paid&&(c.ReservePence<1||c.DailyBudgetPence<c.ReservePence||c.MonthlyBudgetPence<c.ReservePence){return errors.New("Set a daily and monthly GBP budget and per-request reservation")}
 if c.DailyLimit<0||c.DailyLimit>100||(c.Paid&&c.DailyLimit==0){return errors.New("Invalid daily request limit")}
 // The request ceiling applies equally to free and paid configurations.
 // Payment eligibility is independently enforced below.
 if c.Key==""||len(c.Key)>2048||!validResearchModel(c.Model){return errors.New("Provider credentials or model missing or invalid")}
 switch c.Provider{
 case "openrouter":
 if !c.Paid&&!strings.HasSuffix(c.Model,":free"){return errors.New("Paid model requires explicit authorisation")}
 if c.Model=="openrouter/auto"||c.Model=="openrouter/free"{return errors.New("Select an explicit model")}
 case "groq","google":
 if c.Paid||!freeDirectModel(c.Provider,c.Model)||c.DailyLimit<1{return errors.New("Select an approved free-tier model and a daily limit from 1 to 100")}
 case "openai","anthropic":
 if !c.Paid{return errors.New("Direct API requires explicit paid authorisation")}
 default:return errors.New("Unsupported AI provider")
 }
 return nil
}
// A zero daily limit is unlimited only for a validated free-only configuration.
func(c researchProviderConfig) allowanceReached(count int)bool{return (c.DailyLimit>0&&count>=c.DailyLimit)||(c.Paid&&c.DailyLimit<=0)}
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
 DailyBudgetPence int64 `json:"daily_budget_pence"`
 MonthlyBudgetPence int64 `json:"monthly_budget_pence"`
 ReservePence int64 `json:"reserve_pence"`
 Configured bool `json:"configured"`
 Note string `json:"note"`
}
func researchProviderPublicSettings()researchProviderSettings{
 c,err:=loadResearchProviderConfig()
 s:=researchProviderSettings{Provider:c.Provider,Model:c.Model,Paid:c.Paid,DailyLimit:c.DailyLimit,DailyBudgetPence:c.DailyBudgetPence,MonthlyBudgetPence:c.MonthlyBudgetPence,ReservePence:c.ReservePence,Configured:err==nil}
 if !validResearchModel(s.Model){s.Model=""}
 if s.Provider!="openrouter"&&s.Provider!="openai"&&s.Provider!="anthropic"{s.Provider="unconfigured"}
 if err!=nil{s.Note=err.Error()}
 return s
}

func researchProviderConfigPath()string{
 dir:=os.Getenv("STATE_DIRECTORY")
 if dir!="/var/lib/can-research"{return ""}
 return filepath.Join(dir,"provider.json")
}
func readResearchProviderConfig(path string)(researchProviderConfig,error){
 var c researchProviderConfig
 f,err:=os.Open(path);if err!=nil{return c,err};defer f.Close()
 info,err:=f.Stat();if err!=nil{return c,err}
 if !info.Mode().IsRegular()||info.Mode().Perm()!=0600||info.Size()>8192{return c,errors.New("Unsafe provider file")}
 raw,err:=io.ReadAll(io.LimitReader(f,8193));if err!=nil||len(raw)>8192{return c,errors.New("Invalid provider file")}
 return decodeProviderConfig(path,raw)
}
func saveResearchProviderConfig(path string,c researchProviderConfig)error{
 if err:=validateResearchProviderConfig(c);err!=nil{return err}
 f,err:=os.CreateTemp(filepath.Dir(path),".provider-");if err!=nil{return err}
 defer os.Remove(f.Name());defer f.Close()
 if err=f.Chmod(0600);err!=nil{return err}
 raw,err:=encryptProviderConfig(path,c);if err!=nil{return err}
 if _,err=f.Write(raw);err!=nil{return err}
 if err=f.Sync();err!=nil{return err};if err=f.Close();err!=nil{return err}
 return os.Rename(f.Name(),path)
}
