package main

import (
 "context"
 "database/sql"
 "path/filepath"
 "sync"
 "sync/atomic"
 "testing"
 "time"
)

func syntheticTransmissionScope() transmissionScope {
 return transmissionScope{VehicleIdentity:"synthetic-vehicle",ECUIdentity:"synthetic-ecu",FirmwareIdentity:"synthetic-firmware",Interface:"can0",Bitrate:500000,Destination:1,Response:2,Payload:"abcd",Session:"synthetic-session",Conditions:"synthetic-stationary"}
}

func TestTransmissionScopeIdentity(t *testing.T){
 base:=syntheticTransmissionScope()
 digest,err:=base.digest();if err!=nil{t.Fatal(err)}
 changes:=[]func(*transmissionScope){
 func(s *transmissionScope){s.VehicleIdentity="other"},
 func(s *transmissionScope){s.ECUIdentity="other"},
 func(s *transmissionScope){s.FirmwareIdentity="other"},
 func(s *transmissionScope){s.Interface="can1"},
 func(s *transmissionScope){s.Bitrate=125000},
 func(s *transmissionScope){s.Destination=3},
 func(s *transmissionScope){s.Response=4},
 func(s *transmissionScope){s.Extended=true},
 func(s *transmissionScope){s.Payload="abce"},
 func(s *transmissionScope){s.Session="other"},
 func(s *transmissionScope){s.Conditions="other"},
 }
 for i,change:=range changes{s:=base;change(&s);d,e:=s.digest();if e!=nil||d==digest{t.Fatalf("scope change %d not distinguished: %v",i,e)}}
 base.Payload="ABCD";d,e:=base.digest();if e!=nil||d!=digest{t.Fatal("hex normalisation failed")}
 base.VehicleIdentity="";if _,e=base.digest();e==nil{t.Fatal("missing identity accepted")}
}

func TestTransmissionConfirmationOneUse(t *testing.T){
 var c transmissionConfirmation
 now:=time.Now()
 token,err:=c.issue("scope-a",now);if err!=nil{t.Fatal(err)}
 if c.consume("scope-b",token,now){t.Fatal("substituted scope accepted")}
 if c.consume("scope-a",token,now.Add(45*time.Second)){t.Fatal("expired token accepted")}
 token,err=c.issue("scope-a",now);if err!=nil{t.Fatal(err)}
 var count atomic.Int32
 var wg sync.WaitGroup
 for i:=0;i<16;i++{wg.Add(1);go func(){defer wg.Done();if c.consume("scope-a",token,now){count.Add(1)}}()}
 wg.Wait();if count.Load()!=1{t.Fatalf("expected one successful consumption, got %d",count.Load())}
 var restarted transmissionConfirmation
 if restarted.consume("scope-a",token,now){t.Fatal("restart retained confirmation")}
}

func TestTransmissionApprovalRevocationAndDefaultDeny(t *testing.T){
 db,err:=sql.Open("sqlite3",filepath.Join(t.TempDir(),"safety.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 if err=initTransmissionSafety(db);err!=nil{t.Fatal(err)}
 ctx:=context.Background();s:=syntheticTransmissionScope()
 d,err:=s.digest();if err!=nil{t.Fatal(err)}
 approved,err:=recordedTransmissionApproval(ctx,db,s);if err!=nil||approved{t.Fatalf("unknown scope approved: %v %v",approved,err)}
 // Synthetic database fixture, never an application approval operation.
 _,err=db.Exec("INSERT INTO transmission_approvals(scope_digest,scope_json,state,evidence_reference,approved_at) VALUES(?,'{}','approved','synthetic-test',CURRENT_TIMESTAMP)",d);if err!=nil{t.Fatal(err)}
 approved,err=recordedTransmissionApproval(ctx,db,s);if err!=nil||!approved{t.Fatal("fixture not recognised")}
 if err=denyActiveResearchTransmission(ctx,db,s);err==nil{t.Fatal("recorded approval enabled active research")}
 if err=revokeTransmissionApproval(ctx,db,d);err!=nil{t.Fatal(err)}
 approved,err=recordedTransmissionApproval(ctx,db,s);if err!=nil||approved{t.Fatal("revoked approval recognised")}
 var count int
 if err=db.QueryRow("SELECT COUNT(*) FROM transmission_audit WHERE scope_digest=?",d).Scan(&count);err!=nil||count!=2{t.Fatalf("audit count %d: %v",count,err)}
 db.Close()
 if approved,err=recordedTransmissionApproval(ctx,db,s);err==nil||approved{t.Fatal("storage failure did not deny approval")}
}
