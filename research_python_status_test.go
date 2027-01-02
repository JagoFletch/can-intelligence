package main
import("context";"path/filepath";"testing")
func TestPythonQueueEligibleWithoutManualSelection(t *testing.T){
 r,e:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if e!=nil{t.Fatal(e)};defer r.db.Close()
 _,e=r.db.Exec(`INSERT INTO research_objective_hypotheses(id,objective_id,definition,expected,state) VALUES(900,1,'{}','test','candidate'); INSERT INTO research_objective_scripts(objective_id,hypothesis_id,request) VALUES(1,900,'{}'); UPDATE research_selection SET objective_id=0 WHERE id=1`);if e!=nil{t.Fatal(e)}
 s,e:=r.pythonStatus(context.Background());if e!=nil||s.Queued!=1||s.Eligible!=1{t.Fatalf("%+v %v",s,e)}
 if e=r.setEnabled(context.Background(),true);e!=nil{t.Fatal(e)}
 handled,e:=r.runObjectiveScript(context.Background(),fakeResearchExecutor{});if e!=nil||!handled{t.Fatalf("automatic script not selected: %v %v",handled,e)}
 var state string;if e=r.db.QueryRow("SELECT state FROM research_objective_scripts WHERE hypothesis_id=900").Scan(&state);e!=nil||state!="failed"{t.Fatalf("invalid evidence should fail safely: %s %v",state,e)}
}
