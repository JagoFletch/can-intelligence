package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "math/bits"
 "sort"
)

// Observed variation is evidence, not proof that a field is noise.
func initResearchKnowledge(db *sql.DB) error {
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_message_knowledge (
 interface TEXT NOT NULL, can_id INTEGER NOT NULL, extended INTEGER NOT NULL,
 dlc INTEGER NOT NULL, frames INTEGER NOT NULL, batches INTEGER NOT NULL,
 seen_zero INTEGER NOT NULL, seen_one INTEGER NOT NULL,
 first_frame INTEGER NOT NULL,last_frame INTEGER NOT NULL,
 PRIMARY KEY(interface,can_id,extended,dlc));
 CREATE TABLE IF NOT EXISTS research_field_hypotheses(
 id INTEGER PRIMARY KEY, interface TEXT NOT NULL, can_id INTEGER NOT NULL,
 extended INTEGER NOT NULL, dlc INTEGER NOT NULL,start_bit INTEGER NOT NULL,
 bit_length INTEGER NOT NULL, hypothesis TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('candidate','waiting','rejected','validated','disputed')),
 evidence_job_id INTEGER, evidence TEXT NOT NULL DEFAULT '',
 UNIQUE(interface,can_id,extended,dlc,start_bit,bit_length,hypothesis));
 `)
 return err
}

func persistResearchProfile(ctx context.Context, tx *sql.Tx,p *researchProfile,first,last int64)error{
 var zero,one uint64
 for i,b:=range p.first {
  changed:=uint8(p.ChangedMask[i])
  zero|=uint64(^b|changed)<<uint(8*i)
  one|=uint64(b|changed)<<uint(8*i)
 }
 _,err:=tx.ExecContext(ctx,`INSERT INTO research_message_knowledge
 (interface,can_id,extended,dlc,frames,batches,seen_zero,seen_one,first_frame,last_frame)
 VALUES(?,?,?,?,?,1,?,?,?,?)
 ON CONFLICT(interface,can_id,extended,dlc) DO UPDATE SET
 frames=frames+excluded.frames,batches=batches+1,
 seen_zero=seen_zero|excluded.seen_zero,seen_one=seen_one|excluded.seen_one,
 last_frame=excluded.last_frame`,p.Interface,p.CANID,p.Extended,p.DLC,p.Frames,int64(zero),int64(one),first,last)
 return err
}

type researchKnowledge struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 Frames int64 `json:"frames"`
 Batches int64 `json:"batches"`
 ObservedVariable []int `json:"observed_variable_bits"`
 ObservedConstant []int `json:"observed_constant_bits"`
 Confirmed []int `json:"user_confirmed_bits"`
 Unexplained []int `json:"unexplained_variable_bits"`
}
func researchBitList(mask uint64)[]int{
 out:=make([]int,0,bits.OnesCount64(mask))
 for mask!=0{bit:=bits.TrailingZeros64(mask);out=append(out,bit);mask&=mask-1}
 return out
}

// Limit lookup to messages present in the selected batch. No full table scan.
func(r *researchService) knowledgeForBatch(ctx context.Context,summary string,refs []researchReference)([]researchKnowledge,error){
 var profiles []researchProfile
 if err:=json.Unmarshal([]byte(summary),&profiles);err!=nil{return nil,err}
 sort.SliceStable(profiles,func(i,j int)bool{return profiles[i].Frames>profiles[j].Frames})
 if len(profiles)>24{profiles=profiles[:24]}
 out:=make([]researchKnowledge,0,len(profiles))
 for _,p:=range profiles{
 var k researchKnowledge
 var zero,one int64
 err:=r.db.QueryRowContext(ctx,`SELECT interface,can_id,extended,dlc,frames,batches,seen_zero,seen_one
 FROM research_message_knowledge WHERE interface=? AND can_id=? AND extended=? AND dlc=?`,
 p.Interface,p.CANID,p.Extended,p.DLC).Scan(&k.Interface,&k.CANID,&k.Extended,&k.DLC,&k.Frames,&k.Batches,&zero,&one)
 if err==sql.ErrNoRows{continue};if err!=nil{return nil,err}
 variable:=uint64(zero)&uint64(one)
 constant:=uint64(zero)^uint64(one)
 var confirmed uint64
 for _,ref:=range refs{
 if ref.Interface!=k.Interface||ref.CANID!=k.CANID||ref.Extended!=k.Extended||ref.ByteOrder!="little_endian"||ref.StartBit<0||ref.BitLength<1||ref.StartBit>=k.DLC*8||ref.BitLength>k.DLC*8-ref.StartBit{continue}
 for i:=ref.StartBit;i<ref.StartBit+ref.BitLength;i++{confirmed|=uint64(1)<<uint(i)}
 }
 k.ObservedVariable=researchBitList(variable)
 k.ObservedConstant=researchBitList(constant)
 k.Confirmed=researchBitList(confirmed)
 k.Unexplained=researchBitList(variable &^ confirmed)
 out=append(out,k)
 }
 return out,nil
}
