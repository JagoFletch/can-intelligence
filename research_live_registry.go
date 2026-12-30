package main

import (
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "net/http"
 "os"
 "path/filepath"
 "time"
)

const liveRegistryCache="/var/lib/can-intelligence/validated-decoders.json"
const liveRegistryLimit=64*1024

type researchLiveKey struct{ bus string; id uint32; extended bool }
type researchLiveEntry struct{ def liveSignalDefinition; hypothesis passiveHypothesis }

// Validate every entry before accepting any of the snapshot. No generated code
// enters the core application. This initial registry supports voltage only.
func compileResearchRegistry(raw []byte)([]researchLiveEntry,error){
 if len(raw)>liveRegistryLimit{return nil,errors.New("registry too large")}
 var list []validatedResearchDecoder
 if err:=json.Unmarshal(raw,&list);err!=nil{return nil,err}
 if list==nil||len(list)>16{return nil,errors.New("invalid registry size")}
 out:=make([]researchLiveEntry,0,len(list));seen:=map[string]bool{}
 for _,d:=range list{
 h:=d.Definition;v:=d.Evidence
 if d.HypothesisID<=0||d.ID!=fmt.Sprintf("research_%d",d.HypothesisID)||seen[d.ID]||d.Name!="Battery voltage"||h.Unit!="V"||h.validate()!=nil||!v.Eligible||v.HypothesisID!=d.HypothesisID||v.Measurements<3||v.Captures<2||v.Passed!=v.Measurements||v.ReferenceSpan<0.5{return nil,errors.New("invalid registered decoder")}
 seen[d.ID]=true
 def:=liveSignalDefinition{ID:d.ID,Name:d.Name,Unit:h.Unit,Precision:2,Confidence:"matched independent voltage references under tested conditions",Sources:[]liveSignalSource{{Interface:h.Interface,CANID:uint32(h.CANID)}}}
 out=append(out,researchLiveEntry{def,h})
 }
 return out,nil
}
func(m *CaptureManager) replaceResearchRegistry(entries []researchLiveEntry){
 byKey:=make(map[researchLiveKey][]researchLiveEntry)
 for _,e:=range entries{h:=e.hypothesis;k:=researchLiveKey{h.Interface,uint32(h.CANID),h.Extended};byKey[k]=append(byKey[k],e)}
 m.mu.Lock();defer m.mu.Unlock()
 // Preserve samples only where the complete decoding definition is unchanged.
 keep:=map[string]passiveHypothesis{};for _,e:=range entries{keep[e.def.ID]=e.hypothesis}
 for _,old:=range m.researchEntries{if h,ok:=keep[old.def.ID];!ok||h!=old.hypothesis{delete(m.liveSignals,old.def.ID)}}
 m.researchEntries=entries;m.researchByKey=byKey
}
func(m *CaptureManager) observeResearchLocked(f parsedCANFrame,captureID int64,now time.Time){
 if len(m.researchByKey)==0||f.remote||f.error{return}
 for _,e:=range m.researchByKey[researchLiveKey{f.iface,f.canID,f.extended}]{
 h:=e.hypothesis
 if m.liveSignals==nil{m.liveSignals=make(map[string]map[string]liveSignalSample)}
 if m.liveSignals[e.def.ID]==nil{m.liveSignals[e.def.ID]=make(map[string]liveSignalSample)}
 v,ok:=h.decode(f.data)
 if !ok||f.dlc!=h.DLC||v<h.ExpectedMin||v>h.ExpectedMax{delete(m.liveSignals[e.def.ID],f.iface);continue}
 m.liveSignals[e.def.ID][f.iface]=liveSignalSample{value:v,at:now,captureID:captureID}
 }
}
func(m *CaptureManager) researchReadingsLocked(now time.Time)[]liveSignalReading{
 out:=make([]liveSignalReading,0,len(m.researchEntries))
 for _,e:=range m.researchEntries{
 r:=liveSignalReading{liveSignalDefinition:e.def,State:"unavailable"};bus:=e.hypothesis.Interface
 if sample,ok:=m.liveSignals[e.def.ID][bus];ok{
 status:=m.statuses[bus]
 if status.Running&&status.CaptureID==sample.captureID&&!now.Before(sample.at)&&now.Sub(sample.at)<=5*time.Second{v:=sample.value;r.Value=&v;r.Source=bus;r.UpdatedAt=sample.at.UTC().Format(time.RFC3339Nano);r.State="live"}else{r.State="stale"}
 }
 out=append(out,r)
 }
 return out
}
func readRegistryCache(path string)([]byte,error){
 f,err:=os.Open(path);if err!=nil{return nil,err};defer f.Close()
 return io.ReadAll(io.LimitReader(f,liveRegistryLimit+1))
}
func writeRegistryCache(path string,raw []byte)error{
 f,err:=os.CreateTemp(filepath.Dir(path),".validated-decoders-*");if err!=nil{return err}
 defer os.Remove(f.Name());defer f.Close()
 if _,err=f.Write(raw);err!=nil{return err};if err=f.Sync();err!=nil{return err};if err=f.Close();err!=nil{return err}
 return os.Rename(f.Name(),path)
}
// Never invoked from a receiver or UI request. Unavailability retains the
// last accepted snapshot, including across core restarts.
func(m *CaptureManager) syncResearchRegistry(ctx context.Context){
 previous:=[]byte(nil)
 if raw,err:=readRegistryCache(liveRegistryCache);err==nil{if entries,e:=compileResearchRegistry(raw);e==nil{m.replaceResearchRegistry(entries);previous=raw}}
 timer:=time.NewTicker(10*time.Second);defer timer.Stop()
 for{
 requestCtx,cancel:=context.WithTimeout(ctx,750*time.Millisecond)
 req,err:=http.NewRequestWithContext(requestCtx,http.MethodGet,"http://localhost/internal/validated-decoders",nil)
 if err==nil{
 response,e:=researchProxyClient.Do(req)
 if e==nil{
 raw,e:=io.ReadAll(io.LimitReader(response.Body,liveRegistryLimit+1));response.Body.Close()
 if e==nil&&response.StatusCode==200&&string(raw)!=string(previous){
 if entries,e:=compileResearchRegistry(raw);e==nil{
 if writeRegistryCache(liveRegistryCache,raw)==nil{m.replaceResearchRegistry(entries);previous=raw}
 }
 }
 }
 }
 cancel()
 select{case <-ctx.Done():return;case <-timer.C:}
 }
}
func(r *researchService) handleRegisteredDecoders(w http.ResponseWriter,req *http.Request){
 if req.Method!=http.MethodGet{w.WriteHeader(http.StatusMethodNotAllowed);return}
 ctx,cancel:=context.WithTimeout(req.Context(),500*time.Millisecond);defer cancel()
 d,err:=r.registeredDecoders(ctx);if err!=nil{w.WriteHeader(http.StatusServiceUnavailable);return}
 writeJSON(w,200,d)
}
