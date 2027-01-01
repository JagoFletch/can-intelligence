package main
import("testing";"database/sql";"context")
func TestAlignedReferences(t *testing.T){
 csv:="timestamp,request_id,did,value,unit\n2026-12-31T12:00:00Z,7E0,F405,75,°C\n2026-12-31T12:00:01Z,7E0,F405,76,°C\n"
 samples,err:=parseAlignedReferenceCSV(csv);if err!=nil||len(samples)!=2{t.Fatalf("%v %v",samples,err)}
 if _,err=parseAlignedReferenceCSV("timestamp,request_id,did,value,unit\n2026-12-31T12:00:00,7E0,F405,75,°C\n");err==nil{t.Fatal("accepted unzoned timestamp")}
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close();db.SetMaxOpenConns(1)
 if err=initAlignedReferences(db);err!=nil{t.Fatal(err)}
 r:=&researchService{db:db}
 for i:=0;i<2;i++{if _,err=r.importAlignedReferences(context.Background(),csv);err!=nil{t.Fatal(err)}}
 series,err:=r.alignedSeries(context.Background(),"Engine coolant temperature");if err!=nil||len(series)!=1||series[0].Samples!=2{t.Fatalf("%v %v",series,err)}
}
func TestFuelResearchPriority(t *testing.T){
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close()
 if err=initFuelCalibration(db);err!=nil{t.Fatal(err)}
 if researchFuelPriority(context.Background(),db)!=""{t.Fatal("idle fuel state blocked")}
 if _,err=db.Exec("INSERT INTO fuel_calibration_sessions(state,started_at) VALUES('monitoring','test')");err!=nil{t.Fatal(err)}
 if researchFuelPriority(context.Background(),db)!=""{t.Fatal("ordinary waiting blocked")}
 if _,err=db.Exec("UPDATE fuel_calibration_sessions SET candidate=100");err!=nil{t.Fatal(err)}
 if researchFuelPriority(context.Background(),db)==""{t.Fatal("verification did not block research")}
 if _,err=db.Exec("UPDATE fuel_calibration_sessions SET state='receipt_pending'");err!=nil{t.Fatal(err)}
 if researchFuelPriority(context.Background(),db)!=""{t.Fatal("receipt waiting blocked")}
}
