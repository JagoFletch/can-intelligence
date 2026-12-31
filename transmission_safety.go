package main

import (
 "context"
 "crypto/rand"
 "crypto/subtle"
 "sync"
 "time"
 "crypto/sha256"
 "database/sql"
 "encoding/hex"
 "encoding/json"
 "errors"
 "strings"
)

// This register is deliberately independent of research findings. No research
// action or imported knowledge may write approvals. Until identity and fresh
// operating-condition checks are implemented, active research remains denied.
type transmissionScope struct {
 VehicleIdentity string `json:"vehicle_identity"`
 ECUIdentity string `json:"ecu_identity"`
 FirmwareIdentity string `json:"firmware_identity"`
 Interface string `json:"interface"`
 Bitrate int `json:"bitrate"`
 Destination uint32 `json:"destination"`
 Response uint32 `json:"response"`
 Extended bool `json:"extended"`
 Payload string `json:"payload"`
 Session string `json:"session"`
 Conditions string `json:"conditions"`
}

func initTransmissionSafety(db *sql.DB) error {
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS transmission_approvals(
 scope_digest TEXT PRIMARY KEY,
 scope_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','approved','revoked')),
 evidence_reference TEXT NOT NULL DEFAULT '',
 approved_at TEXT,
 revoked_at TEXT,
 created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS transmission_audit(
 id INTEGER PRIMARY KEY,
 scope_digest TEXT NOT NULL DEFAULT '',
 action TEXT NOT NULL CHECK(action IN ('attempt','blocked','completed','failed','approved','revoked')),
 reason TEXT NOT NULL,
 created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
 CREATE INDEX IF NOT EXISTS transmission_audit_scope ON transmission_audit(scope_digest,id);`)
 return err
}

func(s transmissionScope) digest()(string,error){
 for _,id:=range []string{s.VehicleIdentity,s.ECUIdentity,s.FirmwareIdentity}{
 if len(id)>128||strings.TrimSpace(id)==""{return "",errors.New("verified vehicle and ECU identity required")}
 }
 if (s.Interface!="can0"&&s.Interface!="can1")||s.Bitrate<=0{return "",errors.New("physical bus identity required")}
 if s.Destination>0x1fffffff||s.Response>0x1fffffff||(!s.Extended&&(s.Destination>0x7ff||s.Response>0x7ff)){return "",errors.New("invalid address scope")}
 if len(s.Payload)>128||len(s.Payload)==0{return "",errors.New("invalid request scope")}
 p,err:=hex.DecodeString(s.Payload);if err!=nil||len(p)==0{return "",errors.New("invalid request encoding")}
 s.Payload=hex.EncodeToString(p)
 if strings.TrimSpace(s.Session)==""||len(s.Session)>128||strings.TrimSpace(s.Conditions)==""||len(s.Conditions)>256{return "",errors.New("session and operating conditions required")}
 b,err:=json.Marshal(s);if err!=nil{return "",err}
 hash:=sha256.Sum256(b);return hex.EncodeToString(hash[:]),nil
}

// Read-only lookup of recorded approval. A record is NOT a transmission
// permission: actual identity, conditions, service eligibility and frequency
// must be enforced separately at the sending boundary.
func recordedTransmissionApproval(ctx context.Context,db *sql.DB,s transmissionScope)(bool,error){
 digest,err:=s.digest();if err!=nil{return false,err}
 var approved bool
 err=db.QueryRowContext(ctx,"SELECT EXISTS(SELECT 1 FROM transmission_approvals WHERE scope_digest=? AND state='approved' AND approved_at IS NOT NULL AND evidence_reference<>'' AND revoked_at IS NULL)",digest).Scan(&approved)
 return approved,err
}

// No active research transmission is permitted in this release. This function
// is not a substitute for a guard on the existing manual diagnostic paths.
func denyActiveResearchTransmission(ctx context.Context,db *sql.DB,s transmissionScope)error{
 digest,_:=s.digest()
 _,err:=db.ExecContext(ctx,"INSERT INTO transmission_audit(scope_digest,action,reason) VALUES(?,'blocked','Active research transmission not enabled')",digest)
 if err!=nil{return errors.New("Transmission denied; audit storage unavailable")}
 return errors.New("Transmission denied; active research transmission not enabled")
}

func revokeTransmissionApproval(ctx context.Context,db *sql.DB,digest string)error{
 if len(digest)!=64{return errors.New("invalid approval identifier")}
 if _,err:=hex.DecodeString(digest);err!=nil{return errors.New("invalid approval identifier")}
 tx,err:=db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 result,err:=tx.ExecContext(ctx,"UPDATE transmission_approvals SET state='revoked',revoked_at=CURRENT_TIMESTAMP WHERE scope_digest=? AND state='approved'",digest)
 if err!=nil{return err}
 n,err:=result.RowsAffected();if err!=nil{return err};if n!=1{return errors.New("active approval not found")}
 if _,err=tx.ExecContext(ctx,"INSERT INTO transmission_audit(scope_digest,action,reason) VALUES(?,'revoked','Approval withdrawn')",digest);err!=nil{return err}
 return tx.Commit()
}

// An operator's explicit one-use acknowledgement is necessary but not
// sufficient for authorisation. Never persist or reuse a test challenge.
type transmissionConfirmation struct {
 mu sync.Mutex
 token [32]byte
 scope string
 expires time.Time
}
func(c *transmissionConfirmation) issue(scope string,now time.Time)(string,error){
 c.mu.Lock();defer c.mu.Unlock()
 c.scope="";c.expires=time.Time{}
 if _,err:=rand.Read(c.token[:]);err!=nil{return "",err}
 c.scope=scope;c.expires=now.Add(45*time.Second)
 return hex.EncodeToString(c.token[:]),nil
}
func(c *transmissionConfirmation) consume(scope,token string,now time.Time)bool{
 c.mu.Lock();defer c.mu.Unlock()
 decoded,err:=hex.DecodeString(token)
 if err!=nil||len(decoded)!=32||c.scope==""||c.scope!=scope||!now.Before(c.expires)||subtle.ConstantTimeCompare(c.token[:],decoded)!=1{return false}
 c.scope="";c.expires=time.Time{};c.token=[32]byte{}
 return true
}
