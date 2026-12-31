package main

import (
 "context"
 "path/filepath"
 "testing"
 "time"
)

func catalogueTestFrame(bus string,id uint32,ns int64,v byte) catalogueFrame{
 f:=catalogueFrame{key:catalogueKey{Bus:bus,ID:id,DLC:1},timestamp:ns,session:1}
 f.data[0]=v
 return f
}
func TestSignalCatalogueBehaviour(t *testing.T){
 p:=catalogueProfile{Key:catalogueKey{Bus:"can0",ID:0x466,DLC:1}}
 for i,v:=range []byte{0,0,1,1,0,0}{p.observe(catalogueTestFrame("can0",0x466,int64(i+1)*100000000,v),0)}
 if p.Observations!=6||p.Comparisons!=5||p.PayloadChanges!=2||p.Bytes[0].Min!=0||p.Bytes[0].Max!=1||p.Bytes[0].Up!=1||p.Bytes[0].Down!=1{t.Fatalf("invalid byte aggregates: %+v",p.Bytes[0])}
 b:=p.Bits[0]
 if b.Changes!=2||b.Ones!=2||b.CompletedHigh!=1||b.HighTotalNS!=200000000{t.Fatalf("invalid activation: %+v",b)}
 if p.summary().VariableMask!="0000000000000001"{t.Fatal("invalid variable mask")}
}
func TestSignalCatalogueDiscontinuity(t *testing.T){
 p:=catalogueProfile{Key:catalogueKey{Bus:"can0",ID:1,DLC:1}}
 p.observe(catalogueTestFrame("can0",1,100000000,0),0)
 p.observe(catalogueTestFrame("can0",1,200000000,1),0)
 p.observe(catalogueTestFrame("can0",1,300000000,0),1)
 if p.Bits[0].CompletedHigh!=0||p.Bits[0].Changes!=1{t.Fatal("queue loss incorrectly produced activation")}
 p.observe(catalogueTestFrame("can0",1,20000000000,1),1)
 if p.Bits[0].Changes!=1||p.IntervalMaxNS!=19700000000{t.Fatal("long silent gap lost or treated as a transition")}
 f:=catalogueTestFrame("can0",1,20100000000,0);f.session=2;p.observe(f,1)
 if p.Bits[0].Changes!=1{t.Fatal("session transition treated as a bit change")}
}
func TestSignalCatalogueQueueNeverWaits(t *testing.T){
 c:=newSignalCatalogue(filepath.Join(t.TempDir(),"catalogue.json"))
 c.accepting.Store(true)
 f:=parsedCANFrame{iface:"can0",canID:1,dlc:1,data:[]byte{1},timestampNS:1}
 for i:=0;i<catalogueQueueSize+100;i++{c.offer(f,1)}
 if len(c.queue)!=catalogueQueueSize||c.dropped.Load()!=100{t.Fatal("queue not bounded")}
 f.data[0]=9
 if v:=(<-c.queue).data[0];v!=1{t.Fatal("receiver buffer was retained")}
 f.iface="vcan0";c.offer(f,1)
 if len(c.queue)!=catalogueQueueSize-1{t.Fatal("virtual frame entered physical catalogue")}
}
func TestSignalCataloguePersistenceAndBusIdentity(t *testing.T){
 c:=newSignalCatalogue(filepath.Join(t.TempDir(),"catalogue.json"))
 ctx,cancel:=context.WithCancel(context.Background());done:=make(chan struct{})
 go func(){defer close(done);c.run(ctx)}()
 defer cancel()
 deadline:=time.Now().Add(time.Second)
 for !c.accepting.Load(){if time.Now().After(deadline){t.Fatal("worker did not start")};time.Sleep(time.Millisecond)}
 for _,bus:=range []string{"can0","can1"}{
 f:=parsedCANFrame{iface:bus,canID:0x466,dlc:1,data:[]byte{1},timestampNS:100000000}
 c.offer(f,1)
 }
 // Wait for the queue to be consumed, then request a checkpoint.
 for len(c.queue)>0{if time.Now().After(deadline){t.Fatal("queue not consumed")};time.Sleep(time.Millisecond)}
 cancel();select{case <-done:case <-time.After(time.Second):t.Fatal("worker did not stop")}
 d:=c.load();if len(d.Profiles)!=2||d.Accepted!=2{t.Fatalf("missing separate profiles: %d, %d",len(d.Profiles),d.Accepted)}
 if d.Profiles[0].Key.Bus==d.Profiles[1].Key.Bus{t.Fatal("buses combined")}
 for _,p:=range d.Profiles{if p.Observations!=1||p.lastNS!=0{t.Fatal("invalid persisted continuity")}}
}
func BenchmarkSignalCatalogueObserve(b *testing.B){
 p:=catalogueProfile{Key:catalogueKey{Bus:"can0",ID:1,DLC:8}}
 f:=catalogueFrame{key:p.Key,session:1}
 b.ReportAllocs();b.ResetTimer()
 for i:=0;i<b.N;i++{f.timestamp=int64(i+1)*10000000;f.data[0]=byte(i);p.observe(f,0)}
}
