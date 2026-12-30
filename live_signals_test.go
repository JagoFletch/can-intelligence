package main

import (
 "testing"
 "time"
)

func TestAmbientTemperatureDecoder(t *testing.T) {
 for _,tc:=range []struct{iface string; id uint32; data []byte; want float64}{
  {"can0",0x339,[]byte{0,0,0,0,0,0,0xc6,0x20},8},
  {"can1",0x321,[]byte{0,0,0,0,0,0xc6,0x27,0},9.75},
  {"can0",0x339,[]byte{0,0,0,0,0,0,0x01,0xfc},-1},
 }{
  f:=parsedCANFrame{iface:tc.iface,canID:tc.id,data:tc.data,dlc:8}
  v,ok:=decodeAmbientTemperature(f)
  if !ok||v!=tc.want{t.Fatalf("%s: got %v %v, want %v",tc.iface,v,ok,tc.want)}
  f.remote=true
  if _,ok:=decodeAmbientTemperature(f);ok{t.Fatal("accepted remote frame")}
 }
}
func TestLiveSignalFallbackAndFreshness(t *testing.T){
 m:=NewCaptureManager(nil)
 now:=time.Now()
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:1}
 m.statuses["can1"]=CaptureStatus{Running:true,CaptureID:2}
 m.observeLiveSignalsLocked(parsedCANFrame{iface:"can0",canID:0x339,dlc:8,data:[]byte{0,0,0,0,0,0,2,32}},1,now)
 m.observeLiveSignalsLocked(parsedCANFrame{iface:"can1",canID:0x321,dlc:8,data:[]byte{0,0,0,0,0,2,39,0}},2,now)
 r:=m.liveSignalReadings(now)[0]
 if r.Source!="can0"||r.Value==nil||*r.Value!=8{t.Fatalf("primary: %+v",r)}
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:3}
 r=m.liveSignalReadings(now)[0]
 if r.Source!="can1"||r.Value==nil||*r.Value!=9.75{t.Fatalf("fallback: %+v",r)}
 r=m.liveSignalReadings(now.Add(6*time.Second))[0]
 if r.Value!=nil||r.State!="stale"{t.Fatalf("stale: %+v",r)}
}
