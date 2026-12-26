package main

import (
 "encoding/hex"
 "testing"
 "time"
)

func TestParkingCapturedSamples(t *testing.T) {
 cases := []struct{ payload string; raw [4]uint8 }{
  {"000005C4B50035A0", [4]uint8{0,13,13,0}},
  {"000005C4FD0037FF", [4]uint8{31,31,13,0}},
  {"000005C4FD0037E0", [4]uint8{0,31,13,0}},
  {"000005C4FD0FFD80", [4]uint8{0,12,31,31}},
  {"000005C4FD0FB580", [4]uint8{0,12,13,31}},
 }
 for _, c := range cases {
  b, err := hex.DecodeString(c.payload)
  if err != nil {t.Fatal(err)}
  f := parsedCANFrame{iface:"can0",canID:0x22A,dlc:8,data:b}
  got, ok := decodeParkingReading(f)
  if !ok || !got.Active || got.Raw != c.raw {t.Fatalf("%s: got %+v, %v; want %v",c.payload,got,ok,c.raw)}
  f.data[3] = 0x40
  got,ok=decodeParkingReading(f)
  if !ok || got.Active || got.Raw != ([4]uint8{}) {t.Fatal("neutral must clear readings")}
  f.iface="can1"
  if _,ok=decodeParkingReading(f);ok{t.Fatal("unexpected bus accepted")}
 }
}

func TestParkingFreshness(t *testing.T) {
 m:=NewCaptureManager(nil)
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:1}
 m.parkingCaptureID=1
 m.parkingAt=time.Now()
 if _,ok:=m.freshParkingReading();!ok{t.Fatal("fresh sample rejected")}
 m.parkingAt=time.Now().Add(-time.Second)
 if _,ok:=m.freshParkingReading();ok{t.Fatal("stale sample accepted")}
 m.parkingAt=time.Now()
 m.parkingCaptureID=2
 if _,ok:=m.freshParkingReading();ok{t.Fatal("old capture accepted")}
}
