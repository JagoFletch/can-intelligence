package main
import("testing";"time")
func TestLiveTelemetryDecode(t *testing.T){
 f:=parsedCANFrame{data:[]byte{0xfe,0x12}}
 v,raw,label,ok:=decodeLiveValue(f,0,8,true,0.5,1,map[string]string{"-2":"negative"})
 if !ok||v!=0||raw!="-2"||label!="negative"{t.Fatalf("unexpected decode: %v %s %s %v",v,raw,label,ok)}
 if _,_,_,ok:=decodeLiveValue(f,12,8,false,1,0,nil);ok{t.Fatal("short frame accepted")}
}
func TestLiveTelemetryFreshness(t *testing.T){
 m:=NewCaptureManager(nil);s:=&captureSession{id:1,networkID:2};f:=parsedCANFrame{iface:"can0",canID:0x123,data:[]byte{1}}
 m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:1};m.rememberLiveFrame(s,f)
 k:=liveKey{2,0x123,false};if _,ok:=m.liveFrame(k);!ok{t.Fatal("fresh frame missing")}
 old:=m.liveSamples[k];old.at=time.Now().Add(-3*time.Second);m.liveSamples[k]=old
 if _,ok:=m.liveFrame(k);ok{t.Fatal("stale frame accepted")}
 m.rememberLiveFrame(s,f);m.statuses["can0"]=CaptureStatus{Running:true,CaptureID:2}
 if _,ok:=m.liveFrame(k);ok{t.Fatal("previous capture accepted")}
}
