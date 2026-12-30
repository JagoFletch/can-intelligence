package main

import "testing"

func TestObjectivePassiveDecoding(t *testing.T){
 cases:=[]struct{name string;h passiveHypothesis;data []byte;want float64}{
 {"little endian voltage",passiveHypothesis{Interface:"can0",CANID:0x123,DLC:2,StartBit:0,BitLength:16,ByteOrder:"little_endian",Scale:.01,Unit:"V",ExpectedMin:0,ExpectedMax:20},[]byte{0xE2,0x04},12.5},
 {"Motorola voltage",passiveHypothesis{Interface:"can0",CANID:0x123,DLC:2,StartBit:7,BitLength:16,ByteOrder:"big_endian",Scale:.01,Unit:"V",ExpectedMin:0,ExpectedMax:20},[]byte{0x04,0xE2},12.5},
 {"signed little endian",passiveHypothesis{Interface:"can1",CANID:0x123,DLC:1,StartBit:0,BitLength:8,ByteOrder:"little_endian",Signed:true,Scale:1,Unit:"deg",ExpectedMin:-180,ExpectedMax:180},[]byte{0xFE},-2},
 {"signed Motorola",passiveHypothesis{Interface:"can1",CANID:0x123,DLC:2,StartBit:7,BitLength:16,ByteOrder:"big_endian",Signed:true,Scale:.5,Offset:1,Unit:"deg",ExpectedMin:-180,ExpectedMax:180},[]byte{0xFF,0xF8},-3},
 }
 for _,c:=range cases{t.Run(c.name,func(t *testing.T){
 if err:=c.h.validate();err!=nil{t.Fatal(err)}
 got,ok:=c.h.decode(c.data);if !ok||got!=c.want{t.Fatalf("got %v, %v; want %v",got,ok,c.want)}
 if _,ok=c.h.decode(nil);ok{t.Fatal("accepted wrong payload length")}
 })}
}
func TestObjectiveHypothesisBounds(t *testing.T){
 h:=passiveHypothesis{Interface:"can0",CANID:0x123,DLC:2,StartBit:0,BitLength:16,ByteOrder:"big_endian",Scale:1,Unit:"V",ExpectedMin:0,ExpectedMax:20}
 if h.validate()==nil{t.Fatal("accepted Motorola field beyond payload")}
 h.StartBit=7;h.CANID=0x800
 if h.validate()==nil{t.Fatal("accepted invalid standard identifier")}
}
func TestObjectiveQueryBounds(t *testing.T){
 q:=investigationQuery{Interface:"can0",CANID:0x123,CaptureID:1,FirstFrame:1,LastFrame:100001,Limit:512}
 if err:=q.validate();err!=nil{t.Fatal(err)}
 q.LastFrame++;if q.validate()==nil{t.Fatal("accepted excessive frame window")}
 q.LastFrame--;q.Limit++;if q.validate()==nil{t.Fatal("accepted excessive sample")}
 q.Limit--;q.Interface="vcan0";if q.validate()==nil{t.Fatal("accepted simulated bus")}
}
