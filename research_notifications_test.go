package main

import (
 "context"
 "database/sql"
 "path/filepath"
 "testing"
 "time"
)

func TestResearchNotificationSettingsMigration(t *testing.T){
 db,err:=sql.Open("sqlite3",filepath.Join(t.TempDir(),"old.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 _,err=db.Exec("CREATE TABLE research_notification_settings(id INTEGER PRIMARY KEY CHECK(id=1),daily_limit INTEGER NOT NULL CHECK(daily_limit BETWEEN 0 AND 2)); INSERT INTO research_notification_settings VALUES(1,1); CREATE TABLE research_notification_delivery(observation_id INTEGER PRIMARY KEY,shown_at INTEGER NOT NULL); INSERT INTO research_notification_delivery VALUES(7,1000)")
 if err!=nil{t.Fatal(err)}
 if err=initResearchNotifications(db);err!=nil{t.Fatal(err)}
 if err=initResearchNotifications(db);err!=nil{t.Fatal(err)}
 var limit,interval,shown int
 if err=db.QueryRow("SELECT daily_limit,interval_minutes FROM research_notification_settings").Scan(&limit,&interval);err!=nil||limit!=1||interval!=240{t.Fatalf("migration lost settings: %d %d %v",limit,interval,err)}
 if err=db.QueryRow("SELECT shown_at FROM research_notification_delivery WHERE observation_id=7").Scan(&shown);err!=nil||shown!=1000{t.Fatalf("delivery lost: %d %v",shown,err)}
 if _,err=db.Exec("UPDATE research_notification_settings SET daily_limit=20,interval_minutes=5");err!=nil{t.Fatal(err)}
}

func TestResearchNotificationConfigurableRate(t *testing.T){
 r,err:=openResearch(filepath.Join(t.TempDir(),"research.db"),nil);if err!=nil{t.Fatal(err)};defer r.db.Close()
 ctx:=context.Background()
 if err=r.setEnabled(ctx,true);err!=nil{t.Fatal(err)}
 _,err=r.db.Exec("UPDATE research_objectives SET state='waiting_user'; UPDATE research_selection SET objective_id=1; INSERT INTO research_observations(objective_id,kind) VALUES(1,'battery_voltage'),(2,'dpf_equipped'),(3,'cruise_equipped'); UPDATE research_notification_settings SET daily_limit=2,interval_minutes=5")
 if err!=nil{t.Fatal(err)}
 now:=time.Now().Unix()
 n,err:=r.claimResearchNotice(ctx,now);if err!=nil||n==nil{t.Fatalf("first claim: %v %v",n,err)}
 if _,err=r.db.Exec("UPDATE research_selection SET objective_id=2");err!=nil{t.Fatal(err)}
 n,err=r.claimResearchNotice(ctx,now+299);if err!=nil||n!=nil{t.Fatalf("cooldown violated: %v %v",n,err)}
 n,err=r.claimResearchNotice(ctx,now+300);if err!=nil||n==nil{t.Fatalf("second claim: %v %v",n,err)}
 if _,err=r.db.Exec("UPDATE research_selection SET objective_id=3");err!=nil{t.Fatal(err)}
 n,err=r.claimResearchNotice(ctx,now+600);if err!=nil||n!=nil{t.Fatalf("daily limit violated: %v %v",n,err)}
 if _,err=r.db.Exec("UPDATE research_notification_settings SET daily_limit=3");err!=nil{t.Fatal(err)}
 n,err=r.claimResearchNotice(ctx,now+600);if err!=nil||n==nil{t.Fatalf("increased limit not applied: %v %v",n,err)}
 n,err=r.claimResearchNotice(ctx,now+90000);if err!=nil||n!=nil{t.Fatalf("duplicate notice: %v %v",n,err)}
}
