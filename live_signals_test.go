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

func TestGPSBookmarkPosition(t *testing.T){
 // Synthetic 51 degrees 30.5 minutes north, 2 degrees 15.25 minutes west.
 f:=parsedCANFrame{iface:"can1",canID:0x465,dlc:8,data:[]byte{140,120,0x4e,0x22,88,0x9e,0x27,0x10}}
 lat,lon,ok:=decodeGPSPosition(f)
 if !ok || lat<51.50832||lat>51.50835||lon > -2.25415||lon < -2.25418{t.Fatalf("position: %v %v %v",lat,lon,ok)}
 m:=NewCaptureManager(nil);now:=time.Now();m.statuses["can1"]=CaptureStatus{Running:true,CaptureID:1}
 m.observeGPSLocked(f,1,now)
 if _,ok:=m.freshGPSPosition(now);ok{t.Fatal("accepted position without status")}
 m.observeGPSLocked(parsedCANFrame{iface:"can1",canID:0x466,dlc:8,data:make([]byte,8)},1,now)
 m.observeGPSLocked(parsedCANFrame{iface:"can1",canID:0x467,dlc:8,data:[]byte{0x52,0,0,0,0,0,0,0}},1,now)
 if _,ok:=m.freshGPSPosition(now);!ok{t.Fatal("rejected fresh position")}
 if _,ok:=m.freshGPSPosition(now.Add(4*time.Second));ok{t.Fatal("accepted stale position")}
}

func TestFuelSenderRaw(t *testing.T) {
 for _,tc:=range []struct{iface string; id uint32; data []byte; want float64}{
  {"can0",0x264,[]byte{0x80,3,7,0x8c,0,8,0,3},3},
  {"can1",0x1ea,[]byte{0x90,0,0,6,0x30,0x4e,1,0x38},78},
  {"can0",0x264,[]byte{0,3,7,0x8c,0,0,0,0x50},80},
  {"can1",0x1ea,make([]byte,8),0},
 }{
  f:=parsedCANFrame{iface:tc.iface,canID:tc.id,dlc:8,data:tc.data}
  if v,ok:=decodeFuelSenderRaw(f);!ok||v!=tc.want{t.Fatalf("fuel decode: %v %v, want %v",v,ok,tc.want)}
  for _,bad:=range []parsedCANFrame{
   {iface:"vcan0",canID:tc.id,dlc:8,data:tc.data},
   {iface:tc.iface,canID:0x123,dlc:8,data:tc.data},
   {iface:tc.iface,canID:tc.id,dlc:7,data:tc.data[:7]},
   {iface:tc.iface,canID:tc.id,dlc:8,data:tc.data,extended:true},
   {iface:tc.iface,canID:tc.id,dlc:8,data:tc.data,remote:true},
   {iface:tc.iface,canID:tc.id,dlc:8,data:tc.data,error:true},
  }{if _,ok:=decodeFuelSenderRaw(bad);ok{t.Fatalf("accepted invalid frame %+v",bad)}}
 }
}
func TestFuelSenderLiveFallback(t *testing.T){
 m:=NewCaptureManager(nil);now:=time.Now()
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:1}
 m.statuses["can1"]=CaptureStatus{Running:true,CaptureID:2}
 m.observeLiveSignalsLocked(parsedCANFrame{iface:"can0",canID:0x264,dlc:8,data:[]byte{0,0,0,0,0,0,0,80}},1,now)
 m.observeLiveSignalsLocked(parsedCANFrame{iface:"can1",canID:0x1ea,dlc:8,data:[]byte{0,0,0,0,0,79,0,0}},2,now)
 get:=func(at time.Time)liveSignalReading{
  for _,r:=range m.liveSignalReadings(at){if r.ID=="fuel_sender_raw"{return r}}
  t.Fatal("missing fuel catalogue entry");return liveSignalReading{}
 }
 r:=get(now)
 if r.Value==nil||*r.Value!=80||r.Source!="can0"||r.Unit!="raw"{t.Fatalf("primary: %+v",r)}
 m.statuses["can0"]=CaptureStatus{Running:false,CaptureID:1}
 r=get(now)
 if r.Value==nil||*r.Value!=79||r.Source!="can1"{t.Fatalf("fallback: %+v",r)}
 r=get(now.Add(6*time.Second))
 if r.Value!=nil||r.State!="stale"{t.Fatalf("stale: %+v",r)}
}
