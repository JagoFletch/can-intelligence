package main

import ("testing";"time")

func TestGearGateReading(t *testing.T){
 m:=NewCaptureManager(nil)
 now:=time.Now()
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:1}
 feed:=func(id uint32,d []byte,at time.Time){m.observeLiveSignalsLocked(parsedCANFrame{iface:"can0",canID:id,dlc:8,data:d},1,at)}
 read:=func(at time.Time)*float64{for _,r:=range m.liveSignalReadings(at){if r.ID=="current_gear"{return r.Value}};t.Fatal("missing gear signal");return nil}
 for _,pair:=range []struct{raw byte;gear float64}{{15,1},{7,2},{4,3},{3,4},{2,5},{1,6}}{
  now=now.Add(time.Second)
  feed(0x22A,[]byte{0,0,0,0x40,0,0,0,0},now)
  feed(0x253,[]byte{0,0,0,0,0,0,0x08,0},now)
  feed(0x25C,[]byte{0,0,0,0,0,0,pair.raw<<2,0},now)
  if read(now)!=nil{t.Fatal("accepted unstable gear")}
  now=now.Add(350*time.Millisecond)
  feed(0x25C,[]byte{0,0,0,0,0,0,pair.raw<<2,0},now)
  if v:=read(now);v==nil||*v!=pair.gear{t.Fatalf("raw %d: %v",pair.raw,v)}
 }
 feed(0x253,make([]byte,8),now)
 if read(now)!=nil{t.Fatal("stationary forward gear guessed")}
 feed(0x22A,[]byte{0,0,0,0xC4,0,0,0,0},now)
 if v:=read(now);v==nil||*v!=-1{t.Fatal("reverse override missing")}
 if read(now.Add(time.Second))!=nil{t.Fatal("stale reverse accepted")}
 feed(0x22A,[]byte{0,0,0,0x40,0,0,0,0},now)
 feed(0x253,[]byte{0,0,0,0,0,0,8,0},now)
 feed(0x25C,[]byte{0,0,0,0,0,0,9<<2,0},now)
 if read(now)!=nil{t.Fatal("unmapped gear guessed")}
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:2}
 if read(now)!=nil{t.Fatal("previous capture reused")}
}
