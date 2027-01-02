package main
import("testing")
func TestGeminiNativeResponse(t *testing.T){
 b:=[]byte(`{"candidates":[{"finishReason":"STOP","content":{"parts":[{"thought":true,"text":"hidden"},{"text":"{\"ok\":true}"}]}}],"usageMetadata":{"promptTokenCount":20,"candidatesTokenCount":5,"thoughtsTokenCount":3}}`)
 raw,err:=parseResearchProviderJSON("google",b);if err!=nil||raw!=`{"ok":true}`{t.Fatalf("%q %v",raw,err)}
 u:=parseResearchUsage("google",b);if !u.TokensKnown||u.InputTokens!=20||u.OutputTokens!=8||u.ReasoningTokens!=3{t.Fatalf("%+v",u)}
}
func TestResearchDecisionSchemaValidation(t *testing.T){
 system:="Investigate one unresolved vehicle signal."
 if researchResponseSchema(system)==nil{t.Fatal("missing schema")}
 if validateResearchDecisionResponse(system,`{"action":"sample","reason":"test"}`)==nil{t.Fatal("missing query accepted")}
 if validateResearchDecisionResponse(system,`{"action":"park","reason":"insufficient evidence"}`)!=nil{t.Fatal("valid decision rejected")}
}
