package main

import (
 "bufio"
 "context"
 "database/sql"
 "encoding/hex"
 "encoding/json"
 "errors"
 "io"
 "os"
 "strconv"
 "strings"
 "time"
)

type evidenceFileSpec struct{ ID, Name, Path, Condition string }
var historicalEvidenceFiles=[]evidenceFileSpec{
 {"drive","Fuel and temperature drive","/home/mileage/fuel-temp-drive.log","Historical road capture; exact reference timestamps not established."},
 {"gear","Gear position test","/home/mileage/gear-position-test.log","Stationary gear test; consult original experiment notes."},
 {"gear-ii","Gear position ignition II","/home/mileage/gear-position-ignition-II.log","Ignition II gear test."},
 {"steering","Steering angle test","/home/mileage/steering-angle-test.log","Stationary steering test."},
 {"shutdown","Battery shutdown","/home/mileage/battery-shutdown.log","Ignition-off capture; transition time approximate."},
 {"load-base","Electrical load baseline","/var/lib/can-intelligence/research/2026-12-31/battery-ignition-on.log","Ignition II, engine off, accessories off."},
 {"load-lights","Electrical load headlights","/var/lib/can-intelligence/research/2026-12-31/battery-load1.log","Dipped headlights."},
 {"load-blower","Electrical load blower","/var/lib/can-intelligence/research/2026-12-31/battery-load2.log","Headlights and maximum blower."},
 {"load-recovery","Electrical load recovery","/var/lib/can-intelligence/research/2026-12-31/battery-recovery.log","Accessories off."},
 {"fuel-before","Fuel comparison before","/home/mileage/can-research/fuel-before.log","Fuel comparison; reference alignment unverified."},
 {"fuel-after","Fuel comparison after","/home/mileage/can-research/fuel-after.log","Fuel comparison; reference alignment unverified."},
 {"fuel-later","Fuel comparison later","/home/mileage/can-research/fuel-later.log","Fuel comparison; reference alignment unverified."},
}
const evidenceBatchBytes=512*1024
const evidenceMaxProfiles=256
const evidenceMaxFile=256*1024*1024
type evidenceFileStatus struct{
 ID string `json:"id"`
 Name string `json:"name"`
 Condition string `json:"condition"`
 State string `json:"state"`
 Size int64 `json:"size"`
 Indexed int64 `json:"indexed"`
 Frames int64 `json:"frames"`
 Skipped int64 `json:"skipped"`
}
type evidenceByteSummary struct{
 Count uint64 `json:"count"`
 Min byte `json:"min"`
 Max byte `json:"max"`
 First byte `json:"first"`
 Last byte `json:"last"`
 Changes uint64 `json:"changes"`
 Sum uint64 `json:"sum"`
 Ones [8]uint64 `json:"ones"`
}
type evidenceProfile struct{
 Interface string `json:"interface"`
 CANID uint32 `json:"can_id"`
 DLC int `json:"dlc"`
 Count uint64 `json:"count"`
 Bytes [8]evidenceByteSummary `json:"bytes"`
 PairBE [7]uint64 `json:"pair_be"`
 PairLE [7]uint64 `json:"pair_le"`
}
func initEvidenceLibrary(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_evidence_files(
 id TEXT PRIMARY KEY, state TEXT NOT NULL DEFAULT 'pending', size INTEGER NOT NULL DEFAULT 0,
 modified INTEGER NOT NULL DEFAULT 0, indexed INTEGER NOT NULL DEFAULT 0,
 frames INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0,
 profiles TEXT NOT NULL DEFAULT '{}');
 `)
 if err!=nil{return err}
 for _,f:=range historicalEvidenceFiles{if _,err=db.Exec("INSERT OR IGNORE INTO research_evidence_files(id) VALUES(?)",f.ID);err!=nil{return err}}
 // Versioned migration: earlier summaries lack exact bit counts and sums.
 // Preserve the raw files and rebuild only the small local index once.
 _,err=db.Exec(`CREATE TABLE IF NOT EXISTS research_evidence_schema(id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL)`);if err!=nil{return err}
 tx,err:=db.Begin();if err!=nil{return err};defer tx.Rollback()
 var version int
 if err=tx.QueryRow("SELECT COALESCE((SELECT version FROM research_evidence_schema WHERE id=1),0)").Scan(&version);err!=nil{return err}
 if version<2{
  if _,err=tx.Exec("UPDATE research_evidence_files SET state='pending',size=0,modified=0,indexed=0,frames=0,skipped=0,profiles='{}'");err!=nil{return err}
  if _,err=tx.Exec("INSERT INTO research_evidence_schema VALUES(1,2) ON CONFLICT(id) DO UPDATE SET version=2");err!=nil{return err}
 }
 return tx.Commit()
}

// Only fixed local paths. No arbitrary model-controlled file access, no
// transmission, no raw payload duplication, no write to capture storage.
func parseEvidenceLine(line string)(string,uint32,[]byte,bool){
 fields:=strings.Fields(line)
 if len(fields)!=3||!strings.HasPrefix(fields[0],"(")||!strings.HasSuffix(fields[0],")")||fields[1]!="can0"&&fields[1]!="can1"{return "",0,nil,false}
 pair:=strings.Split(fields[2],"#")
 if len(pair)!=2||len(pair[0])!=3||len(pair[1])>16||len(pair[1])%2!=0{return "",0,nil,false}
 id,err:=strconv.ParseUint(pair[0],16,11);if err!=nil{return "",0,nil,false}
 data,err:=hex.DecodeString(pair[1]);if err!=nil{return "",0,nil,false}
 return fields[1],uint32(id),data,true
}
func accumulateEvidence(profiles map[string]*evidenceProfile,line string)bool{
 bus,id,data,ok:=parseEvidenceLine(line);if !ok{return false}
 key:=bus+":"+strconv.FormatUint(uint64(id),16)+":"+strconv.Itoa(len(data))
 p:=profiles[key]
 if p==nil{if len(profiles)>=evidenceMaxProfiles{return false};p=&evidenceProfile{Interface:bus,CANID:id,DLC:len(data)};profiles[key]=p}
 p.Count++
 for i,v:=range data{
  b:=&p.Bytes[i]
  if b.Count==0{b.Min=v;b.Max=v;b.First=v}else{if v<b.Min{b.Min=v};if v>b.Max{b.Max=v};if v!=b.Last{b.Changes++}}
  b.Last=v;b.Count++;b.Sum+=uint64(v)
  for bit:=0;bit<8;bit++{if v&(1<<uint(bit))!=0{b.Ones[bit]++}}
  if i+1<len(data){p.PairBE[i]+=uint64(v)*256+uint64(data[i+1]);p.PairLE[i]+=uint64(data[i+1])*256+uint64(v)}
 }
 return true
}

func(r *researchService) indexEvidenceFile(ctx context.Context,spec evidenceFileSpec)error{
 var offset,size,modified,frames,skipped int64;var raw string
 if err:=r.db.QueryRowContext(ctx,"SELECT indexed,size,modified,frames,skipped,profiles FROM research_evidence_files WHERE id=?",spec.ID).Scan(&offset,&size,&modified,&frames,&skipped,&raw);err!=nil{return err}
 f,err:=os.Open(spec.Path)
 if err!=nil{state:="unreadable";if os.IsNotExist(err){state="missing"};_,err=r.db.ExecContext(ctx,"UPDATE research_evidence_files SET state=? WHERE id=?",state,spec.ID);return err}
 defer f.Close()
 info,err:=f.Stat();if err!=nil{return err}
 if !info.Mode().IsRegular()||info.Size()>evidenceMaxFile{_,err=r.db.ExecContext(ctx,"UPDATE research_evidence_files SET state='unsupported' WHERE id=?",spec.ID);return err}
 profiles:=map[string]*evidenceProfile{}
 if size!=info.Size()||modified!=info.ModTime().UnixNano(){offset=0;frames=0;skipped=0}else if err=json.Unmarshal([]byte(raw),&profiles);err!=nil{return err}
 if _,err=f.Seek(offset,io.SeekStart);err!=nil{return err}
 reader:=bufio.NewReaderSize(f,4096)
 consumed:=0
 for consumed<evidenceBatchBytes{
  if err=ctx.Err();err!=nil{return err}
  line,e:=reader.ReadSlice('\n')
  if len(line)>0{consumed+=len(line);offset+=int64(len(line));if e==bufio.ErrBufferFull{skipped++;for e==bufio.ErrBufferFull{if err=ctx.Err();err!=nil{return err};line,e=reader.ReadSlice('\n');consumed+=len(line);offset+=int64(len(line))}}else if accumulateEvidence(profiles,string(line)){frames++}else{skipped++}}
  if e==io.EOF{break};if e!=nil{return e}
 }
 after,err:=f.Stat();if err!=nil{return err};if after.Size()!=info.Size()||after.ModTime()!=info.ModTime(){return errors.New("Evidence changed while indexing")}
 b,err:=json.Marshal(profiles);if err!=nil{return err}
 state:="indexing";if offset>=info.Size(){state="indexed"}
 _,err=r.db.ExecContext(ctx,"UPDATE research_evidence_files SET state=?,size=?,modified=?,indexed=?,frames=?,skipped=?,profiles=? WHERE id=?",state,info.Size(),info.ModTime().UnixNano(),offset,frames,skipped,string(b),spec.ID)
 return err
}
func(r *researchService) evidenceIndexStep(parent context.Context)error{
 ctx,cancel:=context.WithTimeout(parent,1200*time.Millisecond);defer cancel()
 // Pending files first, then the least-indexed incomplete file.
 // One bounded chunk per research cycle; no full scan or additional goroutine.
 var id string
 err:=r.db.QueryRowContext(ctx,"SELECT id FROM research_evidence_files WHERE state IN ('pending','indexing') ORDER BY CASE WHEN id LIKE 'load-%' THEN 0 ELSE 1 END,CASE WHEN state='pending' THEN 0 ELSE 1 END,indexed,id LIMIT 1").Scan(&id)
 if errors.Is(err,sql.ErrNoRows){
  for _,f:=range historicalEvidenceFiles{var state string;if e:=r.db.QueryRowContext(ctx,"SELECT state FROM research_evidence_files WHERE id=?",f.ID).Scan(&state);e!=nil{return e};if state!="missing"&&state!="unreadable"{continue};h,e:=os.Open(f.Path);if e!=nil{continue};h.Close();return r.indexEvidenceFile(ctx,f)};return nil
 };if err!=nil{return err}
 for _,f:=range historicalEvidenceFiles{if f.ID==id{return r.indexEvidenceFile(ctx,f)}}
 return nil
}
func(r *researchService) evidenceLibrary(ctx context.Context)([]evidenceFileStatus,error){
 out:=make([]evidenceFileStatus,0,len(historicalEvidenceFiles))
 for _,f:=range historicalEvidenceFiles{
  s:=evidenceFileStatus{ID:f.ID,Name:f.Name,Condition:f.Condition}
  if err:=r.db.QueryRowContext(ctx,"SELECT state,size,indexed,frames,skipped FROM research_evidence_files WHERE id=?",f.ID).Scan(&s.State,&s.Size,&s.Indexed,&s.Frames,&s.Skipped);err!=nil{return nil,err}
  out=append(out,s)
 }
 return out,nil
}

func(r *researchService) evidenceField(ctx context.Context,id,bus string,canID int64)([]map[string]any,error){
 if bus!="can0"&&bus!="can1"||canID<0||canID>0x7ff{return nil,errors.New("Invalid evidence query")}
 // Only share counts and change counts; payload values could encode private
 // location, identity, mileage or other unknown information.
 var raw,state string
 if err:=r.db.QueryRowContext(ctx,"SELECT profiles,state FROM research_evidence_files WHERE id=?",id).Scan(&raw,&state);err!=nil{return nil,err}
 if state!="indexed"{return nil,errors.New("Recording not indexed; use available evidence instead")}
 var profiles map[string]*evidenceProfile
 if err:=json.Unmarshal([]byte(raw),&profiles);err!=nil{return nil,err}
 out:=[]map[string]any{}
 for _,p:=range profiles{if p.Interface!=bus||int64(p.CANID)!=canID{continue};changes:=make([]uint64,p.DLC);for i:=range changes{changes[i]=p.Bytes[i].Changes};out=append(out,map[string]any{"interface":bus,"can_id":canID,"dlc":p.DLC,"frames":p.Count,"byte_changes":changes,"coverage":state,"note":"Aggregate changes only; not signal identification."})}
 return out,nil
}
