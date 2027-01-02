package main
import("context";"testing";"database/sql")
func TestAutomaticResearchPriority(t *testing.T){
 db,e:=sql.Open("sqlite3",":memory:");if e!=nil{t.Fatal(e)};defer db.Close();db.SetMaxOpenConns(1)
 for _,init:=range []func(*sql.DB)error{initResearchObjectives,initResearchSelection,initResearchOpportunities,initHypothesisAssessment}{if e=init(db);e!=nil{t.Fatal(e)}}
 r:=&researchService{db:db};ctx:=context.Background()
 first,e:=r.nextScheduledObjective(ctx);if e!=nil||first.Signal!="Battery voltage"{t.Fatalf("automatic selection: %+v %v",first,e)}
 if _,e=db.Exec("UPDATE research_selection SET objective_id=(SELECT id FROM research_objectives WHERE signal='Cruise control')");e!=nil{t.Fatal(e)}
 pinned,e:=r.nextScheduledObjective(ctx);if e!=nil||pinned.Signal!="Cruise control"{t.Fatalf("pin: %+v %v",pinned,e)}
 if _,e=db.Exec("UPDATE research_objectives SET state='waiting_user' WHERE id=?",pinned.ID);e!=nil{t.Fatal(e)}
 other,e:=r.nextScheduledObjective(ctx);if e!=nil||other.ID!=first.ID{t.Fatalf("fallback: %+v %v",other,e)}
 for i:=0;i<2;i++{if _,e=db.Exec("INSERT INTO research_objective_steps(objective_id,kind,request,state) VALUES(?,'decision','{}','failed')",other.ID);e!=nil{t.Fatal(e)}}
 next,e:=r.nextScheduledObjective(ctx);if e!=nil||next.Signal!="DPF regeneration"{t.Fatalf("cooldown fallback: %+v %v",next,e)}
}
