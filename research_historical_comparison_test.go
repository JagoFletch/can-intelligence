package main
import("testing";"fmt")
func TestCompareElectricalStages(t *testing.T){
 var stages [4]map[string]*evidenceProfile
 for i:=range stages{
  stages[i]=map[string]*evidenceProfile{}
  for j:=0;j<30;j++{
   light:=0;if i==1||i==2{light=128}
   blower:=0;if i==2{blower=64}
   // A monotonically changing counter does not recover.
   if !accumulateEvidence(stages[i],fmt.Sprintf("(1.0) can1 1F1#%02X%02X%02X",light,blower,i*40)){t.Fatal("parse")}
  }
 }
 result:=compareElectricalStages(stages);light,blower:=false,false
 for _,c:=range result{
  if c.Field=="B1 mask 0x80"&&c.Condition=="headlight-associated"{light=true}
  if c.Field=="B2 mask 0x40"&&c.Condition=="blower-associated"{blower=true}
  if c.Field=="B3 U8"{t.Fatal("counter accepted")}
 }
 if !light||!blower{t.Fatalf("missing associations: %+v",result)}
}
func TestElectricalComparisonRequiresCoverage(t *testing.T){
 var stages [4]map[string]*evidenceProfile
 stages[0]=map[string]*evidenceProfile{}
 accumulateEvidence(stages[0],"(1.0) can0 350#0000")
 if len(compareElectricalStages(stages))!=0{t.Fatal("incomplete experiment accepted")}
}
