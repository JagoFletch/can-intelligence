package main
import("testing";"context";"database/sql";"os";"path/filepath")
func TestEvidenceIndexResume(t *testing.T){
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close();db.SetMaxOpenConns(1)
 if err=initEvidenceLibrary(db);err!=nil{t.Fatal(err)}
 f:=filepath.Join(t.TempDir(),"test.log")
 if err=os.WriteFile(f,[]byte("(1.0) can0 444#0102\n(2.0) can0 444#0202\ninvalid\n"),0600);err!=nil{t.Fatal(err)}
 r:=&researchService{db:db};spec:=evidenceFileSpec{ID:historicalEvidenceFiles[0].ID,Path:f}
 for i:=0;i<2;i++{if err=r.indexEvidenceFile(context.Background(),spec);err!=nil{t.Fatal(err)}}
 var n,skipped int;var state string
 if err=db.QueryRow("SELECT frames,skipped,state FROM research_evidence_files WHERE id=?",spec.ID).Scan(&n,&skipped,&state);err!=nil||n!=2||skipped!=1||state!="indexed"{t.Fatalf("%d %d %s %v",n,skipped,state,err)}
 v,err:=r.evidenceField(context.Background(),spec.ID,"can0",0x444);if err!=nil||len(v)!=1{t.Fatalf("%v %v",v,err)}
 if v[0]["byte_changes"].([]uint64)[0]!=1{t.Fatal("incorrect transitions")}
}
