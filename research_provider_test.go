package main

import (
 "context"
 "strings"
 "io"
 "encoding/json"
 "path/filepath"
 "testing"
 "time"
)

func TestResearchFallbackCountsEveryAttempt(t *testing.T){
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 ctx:=context.Background()
 if err=r.setEnabled(ctx,true);err!=nil{t.Fatal(err)}
 day:=time.Now().UTC().Format("2006-01-02")
 if _,err=r.db.Exec("INSERT INTO research_objective_steps(objective_id,kind,request,state,day) VALUES(1,'decision','{}','running',?)",day);err!=nil{t.Fatal(err)}
 preferred:="recursive/flint-v1.1:free"
 var attempted []string
 mock:=func(ctx context.Context,model,key,system,summary string)(string,error){
 attempted=append(attempted,model)
 if len(attempted)==1{return "",&researchProviderError{Status:429,RetryAfter:2*time.Minute}}
 return "{\"action\":\"park\"}",nil
 }
 raw,err:=r.requestWithFallbackUsing(ctx,preferred,"test-key","system","input",mock)
 if err!=nil||raw==""||len(attempted)!=2||attempted[0]!=preferred||attempted[1]==preferred{t.Fatalf("fallback failed: %v %v",attempted,err)}
 var count int
 if err=r.db.QueryRow("SELECT COUNT(*) FROM research_objective_steps WHERE day=?",day).Scan(&count);err!=nil||count!=2{t.Fatalf("incorrect usage %d %v",count,err)}
 var until int64
 if err=r.db.QueryRow("SELECT cooldown_until FROM research_provider_health WHERE model=?",preferred).Scan(&until);err!=nil||until<time.Now().Add(110*time.Second).Unix(){t.Fatalf("cooldown not retained: %d %v",until,err)}
 if len(researchProviderOrder("paid-model"))!=0{t.Fatal("paid model accepted by free policy")}
}

func TestResearchFallbackRespectsDailyBudget(t *testing.T){
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 ctx:=context.Background()
 if err=r.setEnabled(ctx,true);err!=nil{t.Fatal(err)}
 day:=time.Now().UTC().Format("2006-01-02")
 for i:=0;i<10;i++{if _,err=r.db.Exec("INSERT INTO research_objective_steps(objective_id,kind,request,state,day) VALUES(1,'decision','{}','running',?)",day);err!=nil{t.Fatal(err)}}
 calls:=0
 _,err=r.requestWithFallbackUsing(ctx,"recursive/flint-v1.1:free","test-key","system","input",func(context.Context,string,string,string,string)(string,error){calls++;return "",&researchProviderError{Status:429}})
 if err==nil||calls!=1{t.Fatalf("budget exceeded: calls=%d err=%v",calls,err)}
}

func TestResearchFreeDailyAllowance(t *testing.T){
 c:=researchProviderConfig{Provider:"openrouter",Model:"recursive/flint-v1.1:free",Key:"synthetic-test-key"}
 for _,limit:=range []int{0,1,10,20,50,100,1000,1000000}{
 c.DailyLimit=limit
 if err:=validateResearchProviderConfig(c);err!=nil{t.Fatalf("free allowance %d rejected: %v",limit,err)}
 }
 for _,limit:=range []int{-1,1000001}{
 c.DailyLimit=limit
 if err:=validateResearchProviderConfig(c);err==nil{t.Fatalf("invalid allowance %d accepted",limit)}
 }
 c.DailyLimit=100
 for _,model:=range []string{"paid-model","openrouter/auto","openrouter/free"}{
 c.Model=model
 if err:=validateResearchProviderConfig(c);err==nil{t.Fatalf("unapproved model %s accepted",model)}
 }
}

func TestUnlimitedResearchOnlyFree(t *testing.T){
 c:=researchProviderConfig{Provider:"openrouter",Model:"recursive/flint-v1.1:free",Key:"test-key",DailyLimit:0}
 if err:=validateResearchProviderConfig(c);err!=nil||c.allowanceReached(100000){t.Fatalf("unlimited free configuration rejected: %v",err)}
 c.Paid=true
 if validateResearchProviderConfig(c)==nil||!c.allowanceReached(0){t.Fatal("unlimited paid configuration accepted")}
 c.Paid=false;c.DailyLimit=50
 if c.allowanceReached(49)||!c.allowanceReached(50){t.Fatal("configured free limit not enforced")}
}

type researchTestBrokenReader struct{err error}
func(r researchTestBrokenReader)Read([]byte)(int,error){return 0,r.err}

func TestResearchProviderEnvelopeBounds(t *testing.T){
 payload,_:=json.Marshal(map[string]any{"choices":[]any{map[string]any{"finish_reason":"stop","message":map[string]any{"content":"{\"action\":\"park\"}","reasoning":strings.Repeat("r",100*1024)}}}})
 b,err:=readResearchProviderBody(strings.NewReader(string(payload)))
 if err!=nil{t.Fatal(err)}
 if raw,err:=parseResearchProviderJSON("openrouter",b);err!=nil||raw!="{\"action\":\"park\"}"{t.Fatalf("valid response rejected: %v",err)}
 for _,tc:=range []struct{r io.Reader;want string}{
 {strings.NewReader(strings.Repeat("x",512*1024+1)),"Provider response exceeds envelope limit"},
 {researchTestBrokenReader{io.ErrUnexpectedEOF},"Provider response read failed"},
 {researchTestBrokenReader{context.DeadlineExceeded},"Provider response timed out"},
 }{if _,err:=readResearchProviderBody(tc.r);err==nil||err.Error()!=tc.want{t.Fatalf("wanted %q, got %v",tc.want,err)}}
 oversized,_:=json.Marshal(map[string]any{"choices":[]any{map[string]any{"message":map[string]any{"content":"{\"data\":\""+strings.Repeat("x",65536)+"\"}"}}}})
 if _,err:=parseResearchProviderJSON("openrouter",oversized);err==nil||err.Error()!="Provider JSON content exceeds limit"{t.Fatalf("oversized JSON accepted: %v",err)}
}
