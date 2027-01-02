package main
import("bytes";"context";"database/sql";"encoding/json";"io";"strings";"testing")
func TestDecisionHistoryAllRows(t *testing.T){
 db,e:=sql.Open("sqlite3",":memory:");if e!=nil{t.Fatal(e)};defer db.Close();db.SetMaxOpenConns(1)
 if e=initResearchObjectives(db);e!=nil{t.Fatal(e)}
 if e=initResearchSelection(db);e!=nil{t.Fatal(e)}
 for i:=0;i<150;i++{
  state:="completed";if i%2==0{state="failed"}
  result:=strings.Repeat("evidence ",100)
  if _,e=db.Exec("INSERT INTO research_objective_steps(objective_id,kind,request,state,result) VALUES(0,'provider_retry','{}',?,?)",state,result);e!=nil{t.Fatal(e)}
 }
 var b bytes.Buffer;n,e:=writeDecisionHistory(context.Background(),db,&b);if e!=nil||n!=150{t.Fatalf("count %d: %v",n,e)}
 d:=json.NewDecoder(&b)
 for i:=1;i<=150;i++{var row decisionExportRow;if e=d.Decode(&row);e!=nil||row.ID!=int64(i)||len(row.Result)!=900{t.Fatalf("row %d: %+v %v",i,row,e)}}
 var extra decisionExportRow;if e=d.Decode(&extra);e!=io.EOF{t.Fatalf("unexpected trailing data: %v",e)}
}
