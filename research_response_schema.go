package main
import("strings";"encoding/json";"errors")
func schemaObject(properties map[string]any)map[string]any{
 required:=[]string{};for k:=range properties{required=append(required,k)}
 return map[string]any{"type":"object","properties":properties,"required":required,"additionalProperties":false}
}
func schemaType(t string)map[string]any{return map[string]any{"type":t}}
func researchResponseSchema(system string)map[string]any{
 if strings.HasPrefix(system,"Return exactly the JSON object"){return schemaObject(map[string]any{"ok":schemaType("boolean")})}
 if !strings.HasPrefix(system,"Investigate one unresolved vehicle signal."){return nil}
 props:=map[string]any{}
 for _,k:=range []string{"evidence_id","diagnostic_series","reason","bus","catalogue_mode","repository","revision","path","term","expected","reference","observation","script","experiment"}{props[k]=schemaType("string")}
 for _,k:=range []string{"evidence_can_id","query_index","before","source_id","hypothesis_id"}{props[k]=schemaType("integer")}
 props["action"]=map[string]any{"type":"string","enum":[]string{"search","files","fetch","find","hypothesis","catalogue","diagnostic_correlate","evidence_field","captures","sample","compare","correlate","script","experiment","ask","park"}}
 q:=schemaObject(map[string]any{"interface":schemaType("string"),"can_id":schemaType("integer"),"extended":schemaType("boolean"),"capture_id":schemaType("integer"),"first_frame":schemaType("integer"),"last_frame":schemaType("integer"),"limit":schemaType("integer")})
 q["type"]=[]string{"object","null"};props["query"]=q;props["reference_query"]=q
 h:=schemaObject(map[string]any{"interface":schemaType("string"),"can_id":schemaType("integer"),"extended":schemaType("boolean"),"dlc":schemaType("integer"),"start_bit":schemaType("integer"),"bit_length":schemaType("integer"),"byte_order":schemaType("string"),"signed":schemaType("boolean"),"scale":schemaType("number"),"offset":schemaType("number"),"unit":schemaType("string"),"expected_min":schemaType("number"),"expected_max":schemaType("number")})
 h["type"]=[]string{"object","null"};props["hypothesis"]=h
 props["hypothesis_ids"]=map[string]any{"type":"array","items":schemaType("integer")}
 return schemaObject(props)
}
func validateResearchDecisionResponse(system,raw string)error{
 if !strings.HasPrefix(system,"Investigate one unresolved vehicle signal."){return nil}
 var d objectiveDecision
 if json.Unmarshal([]byte(raw),&d)!=nil||strings.TrimSpace(d.Reason)==""||len(d.Reason)>500{return errors.New("Provider returned invalid decision JSON")}
 switch d.Action{
 case "search":if d.QueryIndex>=0{return nil}
 case "files":if d.Repository!=""{return nil}
 case "fetch":if d.Repository!=""&&d.Revision!=""&&d.Path!=""{return nil}
 case "find":if d.SourceID>0&&d.Term!=""{return nil}
 case "hypothesis":if d.SourceID>0&&d.Hypothesis!=nil&&d.Hypothesis.validate()==nil&&d.Expected!=""{return nil}
 case "catalogue","park":return nil
 case "captures":if d.Bus=="can0"||d.Bus=="can1"{return nil}
 case "evidence_field":if d.EvidenceID!=""&&(d.Bus=="can0"||d.Bus=="can1"){return nil}
 case "sample","script","correlate","diagnostic_correlate":if d.HypothesisID>0&&d.Query!=nil&&d.Query.validate()==nil{return nil}
 case "compare":if len(d.HypothesisIDs)>=2&&len(d.HypothesisIDs)<=4&&d.Query!=nil&&d.Query.validate()==nil{return nil}
 case "experiment":if d.HypothesisID>0&&d.Experiment!=""{return nil}
 case "ask":if d.HypothesisID>0&&d.Observation!=""{return nil}
 }
 return errors.New("Provider returned invalid decision JSON")
}
