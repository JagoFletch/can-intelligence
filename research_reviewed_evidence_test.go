package main
import("database/sql";"testing")
func TestReviewedEvidenceSeeds(t *testing.T){
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close();db.SetMaxOpenConns(1)
 if err=initResearchObjectives(db);err!=nil{t.Fatal(err)}
 if err=initResearchOpportunities(db);err!=nil{t.Fatal(err)}
 for i:=0;i<2;i++{if err=initReviewedEvidence(db);err!=nil{t.Fatal(err)}}
 var n int
 if err=db.QueryRow("SELECT COUNT(*) FROM research_reviewed_evidence").Scan(&n);err!=nil||n!=len(reviewedEvidenceLeads){t.Fatalf("seed count %d: %v",n,err)}
 if err=db.QueryRow("SELECT COUNT(*) FROM research_objective_hypotheses").Scan(&n);err!=nil||n!=0{t.Fatal("reviewed leads must not create validated definitions")}
 if _,err=db.Exec("UPDATE research_objectives SET state='parked' WHERE signal='Engine RPM'");err!=nil{t.Fatal(err)}
 if err=initReviewedEvidence(db);err!=nil{t.Fatal(err)}
 var state string;if err=db.QueryRow("SELECT state FROM research_objectives WHERE signal='Engine RPM'").Scan(&state);err!=nil||state!="parked"{t.Fatal("existing state overwritten")}
}
