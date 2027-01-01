package main
import("testing";"database/sql";"context";"math")
func TestHistoricalDiagnosticReferences(t *testing.T){
 refs,err:=decodeDiagnosticReferences(historicalDiagnosticCSV);if err!=nil{t.Fatal(err)}
 if len(refs)<20{t.Fatalf("only %d references",len(refs))}
 expected:=map[string]float64{"F405":75,"F45C":81,"F442":12.363,"F42F":92.0*100/255,"F43C":119.8,"F43E":156.7}
 for _,r:=range refs{if r.Alignment!="unaligned"{t.Fatal("invented alignment")};if v,ok:=expected[r.DID];ok{if math.Abs(r.Value-v)>0.0001{t.Fatalf("%s %v",r.DID,r.Value)};delete(expected,r.DID)}}
 if len(expected)!=0{t.Fatal(expected)}
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close();db.SetMaxOpenConns(1)
 for i:=0;i<2;i++{if err=initDiagnosticReferences(db);err!=nil{t.Fatal(err)}}
 r:=&researchService{db:db};all,err:=r.diagnosticReferences(context.Background(),"");if err!=nil||len(all)!=len(refs)+3{t.Fatalf("%d %v",len(all),err)}
}
func TestDiagnosticRejectInvalidReplies(t *testing.T){
 raw:="Transaction,Bus,Request CAN ID,DID,UDS request,Adapter response,Status\n1,HS,7E0,F405,22F405,7F2231,negative\n2,HS,7E0,F405,22F405,62F405,positive\n3,HS,726,F405,22F405,62F40573,positive\n"
 refs,err:=decodeDiagnosticReferences(raw);if err!=nil||len(refs)!=0{t.Fatalf("%v %v",refs,err)}
}
