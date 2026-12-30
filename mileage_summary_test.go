package main
import("testing";"path/filepath";"database/sql";"os")
func TestMileageSnapshot(t *testing.T){
 path:=filepath.Join(t.TempDir(),"logger.db")
 if _,_,err:=mileageSnapshot(path);err==nil{t.Fatal("missing db accepted")}
 if _,err:=os.Stat(path);!os.IsNotExist(err){t.Fatal("reader created db")}
 db,err:=sql.Open("sqlite3",path);if err!=nil{t.Fatal(err)};defer db.Close()
 if _,err=db.Exec("CREATE TABLE shifts(id INTEGER PRIMARY KEY,state TEXT,record TEXT); INSERT INTO shifts VALUES(1,'complete','{\"mileage_start\":123,\"end_mileage\":130}');");err!=nil{t.Fatal(err)}
 state,rec,err:=mileageSnapshot(path);if err!=nil||state!="complete"||rec.StartMiles==nil||*rec.StartMiles!=123||rec.EndMiles==nil||*rec.EndMiles!=130{t.Fatalf("bad snapshot: %s %+v %v",state,rec,err)}
}
