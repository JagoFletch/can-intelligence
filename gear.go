package main

import "time"

// Numeric API convention: -1 reverse, 1..6 forward, null unknown.
// This is an inferred transmission ratio, not a physical lever sensor.
type gearObservation struct {
 captureID int64
 raw byte
 gearAt, speedAt, reverseAt time.Time
 speed float64
 reverse bool
 pending int
 pendingAt time.Time
 stable int
}
func(g *gearObservation) observe(f parsedCANFrame,captureID int64,now time.Time){
 if f.iface!="can0"||f.extended||f.remote||f.error||f.dlc!=8||len(f.data)!=8{return}
 switch f.canID{case 0x25C,0x253,0x22A:default:return}
 if g.captureID!=captureID{*g=gearObservation{captureID:captureID}}
 switch f.canID{
 case 0x25C:g.raw=(f.data[6]>>2)&15;g.gearAt=now
 case 0x253:g.speed=float64(uint16(f.data[6])<<8|uint16(f.data[7]))*.01;g.speedAt=now
 case 0x22A:g.reverse=f.data[3]==0xC4;g.reverseAt=now
 }
 next:=g.candidate(now)
 if next!=g.pending{g.pending=next;g.pendingAt=now;g.stable=0}
 if next==-1 || (next!=0 && now.Sub(g.pendingAt)>=300*time.Millisecond){g.stable=next}
}
func gearFresh(at,now time.Time)bool{return !at.IsZero()&&!now.Before(at)&&now.Sub(at)<=750*time.Millisecond}
func(g *gearObservation) candidate(now time.Time)int{
 if !gearFresh(g.reverseAt,now){return 0}
 if g.reverse{return -1}
 if !gearFresh(g.gearAt,now)||!gearFresh(g.speedAt,now)||g.speed<8.04672{return 0}
 switch g.raw{case 15:return 1;case 7:return 2;case 4:return 3;case 3:return 4;case 2:return 5;case 1:return 6}
 return 0
}
func(g *gearObservation) reading(def liveSignalDefinition,status CaptureStatus,now time.Time)liveSignalReading{
 r:=liveSignalReading{liveSignalDefinition:def,State:"unavailable"}
 if !status.Running||status.CaptureID!=g.captureID{return r}
 next:=g.candidate(now)
 if next==0||next!=g.stable{return r}
 value:=float64(next);r.Value=&value;r.Source="can0";r.State="live"
 at:=g.gearAt;if next==-1{at=g.reverseAt}
 r.UpdatedAt=at.UTC().Format(time.RFC3339Nano)
 return r
}
