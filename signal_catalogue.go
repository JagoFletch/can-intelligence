package main

import (
 "context"
 "encoding/json"
 "fmt"
 "io"
 "log"
 "math/bits"
 "net/http"
 "os"
 "path/filepath"
 "sort"
 "sync/atomic"
 "time"
)

// One bounded record per physical bus, identifier, identifier format and
// payload length. Never keep an ever-growing list of observed payloads.
const catalogueMaxProfiles=2048
const catalogueQueueSize=256
const catalogueMaxFile=32*1024*1024
const catalogueGapNS=int64(5*time.Second)

type catalogueKey struct {
 Bus string `json:"bus"`
 ID uint32 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
}
type catalogueFrame struct {
 key catalogueKey
 timestamp int64
 session int64
 sequence uint64
 data [8]byte
}
type catalogueByte struct {
 Min uint8 `json:"min"`
 Max uint8 `json:"max"`
 Changes uint64 `json:"changes"`
 Up uint64 `json:"up"`
 Down uint64 `json:"down"`
}
type catalogueBit struct {
 Changes uint64 `json:"changes"`
 Ones uint64 `json:"ones"`
 CompletedHigh uint64 `json:"completed_high"`
 HighTotalNS uint64 `json:"high_total_ns"`
 HighMaxNS uint64 `json:"high_max_ns"`
}
type catalogueProfile struct {
 Key catalogueKey `json:"key"`
 Observations uint64 `json:"observations"`
 FirstNS int64 `json:"first_ns"`
 LastNS int64 `json:"last_ns"`
 Comparisons uint64 `json:"comparisons"`
 Intervals uint64 `json:"intervals"`
 IntervalTotalNS uint64 `json:"interval_total_ns"`
 IntervalMinNS uint64 `json:"interval_min_ns"`
 IntervalMaxNS uint64 `json:"interval_max_ns"`
 PayloadChanges uint64 `json:"payload_changes"`
 Bytes [8]catalogueByte `json:"bytes"`
 Bits [64]catalogueBit `json:"bits"`
 History *catalogueHistory `json:"history,omitempty"`
 // Continuity is deliberately not persisted across process restarts.
 last [8]byte
 session int64
 epoch uint64
 lastNS int64
 highStart [64]int64
}
type catalogueDisk struct {
 Schema int `json:"schema"`
 Profiles []catalogueProfile `json:"profiles"`
 Accepted uint64 `json:"accepted"`
 Dropped uint64 `json:"dropped"`
 Uncatalogued uint64 `json:"uncatalogued"`
 UpdatedAt int64 `json:"updated_at"`
}
type signalCatalogue struct {
 queue chan catalogueFrame
 seq [2]atomic.Uint64
 dropped atomic.Uint64
 accepting atomic.Bool
 snapshot atomic.Pointer[catalogueDisk]
 path string
}
func newSignalCatalogue(path string)*signalCatalogue{
 return &signalCatalogue{queue:make(chan catalogueFrame,catalogueQueueSize),path:path}
}
func catalogueBus(bus string)int{
 switch bus{case "can0":return 0;case "can1":return 1};return -1
}
// This is the entire receiver-side workload. No locks, disk operations,
// network calls, waits, or references to mutable receiver payload buffers.
func(c *signalCatalogue) offer(f parsedCANFrame,session int64){
 if c==nil||!c.accepting.Load()||f.remote||f.error||f.dlc<0||f.dlc>8||len(f.data)!=f.dlc||f.timestampNS<=0{return}
 bus:=catalogueBus(f.iface);if bus<0{return}
 entry:=catalogueFrame{key:catalogueKey{f.iface,f.canID,f.extended,f.dlc},timestamp:f.timestampNS,session:session,sequence:c.seq[bus].Add(1)}
 copy(entry.data[:],f.data)
 select{case c.queue<-entry:default:c.dropped.Add(1)}
}
func(p *catalogueProfile) observe(f catalogueFrame,epoch uint64){
 first:=p.Observations==0
 if first{p.FirstNS=f.timestamp}
 if f.timestamp<p.FirstNS{p.FirstNS=f.timestamp}
 if f.timestamp>p.LastNS{p.LastNS=f.timestamp}
 delta:=f.timestamp-p.lastNS
 sameStream:=!first&&p.session==f.session&&p.epoch==epoch&&p.lastNS>0&&delta>0
 continuous:=sameStream&&delta<=catalogueGapNS
 if sameStream{
 ns:=uint64(delta);p.Intervals++;p.IntervalTotalNS+=ns
 if p.IntervalMinNS==0||ns<p.IntervalMinNS{p.IntervalMinNS=ns}
 if ns>p.IntervalMaxNS{p.IntervalMaxNS=ns}
 }
 if continuous{p.Comparisons++}else{p.highStart=[64]int64{}}
 changed:=false
 for i:=0;i<f.key.DLC;i++{
 v:=f.data[i];b:=&p.Bytes[i]
 if first||v<b.Min{b.Min=v};if first||v>b.Max{b.Max=v}
 if continuous&&v!=p.last[i]{changed=true;b.Changes++;if v>p.last[i]{b.Up++}else{b.Down++}}
 // Count every observed high bit, but only infer transitions across
 // continuous samples. Unseen intervals never become activations.
 for bit:=0;bit<8;bit++{
 j:=i*8+bit;m:=byte(1<<uint(bit));high:=v&m!=0;old:=p.last[i]&m!=0
 q:=&p.Bits[j];if high{q.Ones++}
 if continuous&&high!=old{q.Changes++;if high{p.highStart[j]=f.timestamp}else{
 if start:=p.highStart[j];start>0&&f.timestamp>start{duration:=uint64(f.timestamp-start);q.CompletedHigh++;q.HighTotalNS+=duration;if duration>q.HighMaxNS{q.HighMaxNS=duration}}
 p.highStart[j]=0
 }}
 }
 }
 if changed{p.PayloadChanges++}
 p.Observations++;p.last=f.data;p.lastNS=f.timestamp;p.session=f.session;p.epoch=epoch
}

func(c *signalCatalogue) load() catalogueDisk{
 empty:=catalogueDisk{Schema:1}
 f,err:=os.Open(c.path);if os.IsNotExist(err){return empty};if err!=nil{log.Printf("Signal catalogue unavailable: %v",err);return catalogueDisk{}};defer f.Close()
 data,err:=io.ReadAll(io.LimitReader(f,catalogueMaxFile+1))
 var d catalogueDisk
 if err!=nil||len(data)>catalogueMaxFile||json.Unmarshal(data,&d)!=nil||d.Schema!=1||len(d.Profiles)>catalogueMaxProfiles{
 log.Printf("Signal catalogue snapshot invalid; preserving file and disabling profiling");return catalogueDisk{}
 }
 historyProfiles:=0
 for _,p:=range d.Profiles{if p.History!=nil{historyProfiles++;if historyProfiles>catalogueHistoryMaxProfiles||!p.History.valid(){return catalogueDisk{}}}}
 for _,p:=range d.Profiles{if catalogueBus(p.Key.Bus)<0||p.Key.DLC<0||p.Key.DLC>8||p.Key.ID>0x1fffffff||(!p.Key.Extended&&p.Key.ID>0x7ff){return catalogueDisk{}}}
 return d
}
func(c *signalCatalogue) persist(d *catalogueDisk)error{
 raw,err:=json.Marshal(d);if err!=nil{return err};if len(raw)>catalogueMaxFile{return fmt.Errorf("catalogue size limit reached")}
 f,err:=os.CreateTemp(filepath.Dir(c.path),".signal-catalogue-");if err!=nil{return err};defer os.Remove(f.Name());defer f.Close()
 if _,err=f.Write(raw);err!=nil{return err};if err=f.Sync();err!=nil{return err};if err=f.Close();err!=nil{return err}
 return os.Rename(f.Name(),c.path)
}
func(c *signalCatalogue) run(ctx context.Context){
 d:=c.load();if d.Schema!=1{return}
 profiles:=make(map[catalogueKey]*catalogueProfile,len(d.Profiles))
 for i:=range d.Profiles{p:=d.Profiles[i];profiles[p.Key]=&p}
 c.snapshot.Store(&d)
 c.accepting.Store(true);defer c.accepting.Store(false)
 var previous,epochs [2]uint64
 var accepted,uncatalogued uint64
 historyProfiles:=0
 for _,p:=range profiles{if p.History!=nil{historyProfiles++}}
 dirty:=false
 var lastSavedDrops uint64
 publish:=func(){
 if !dirty&&c.dropped.Load()==lastSavedDrops{return}
 // Separate bounded file: never acquire the main SQLite connection.
 next:=&catalogueDisk{Schema:1,Accepted:d.Accepted+accepted,Dropped:d.Dropped+c.dropped.Load(),Uncatalogued:d.Uncatalogued+uncatalogued,UpdatedAt:time.Now().Unix(),Profiles:make([]catalogueProfile,0,len(profiles))}
 for _,p:=range profiles{copyProfile:=*p;if p.History!=nil{h:=*p.History;copyProfile.History=&h};next.Profiles=append(next.Profiles,copyProfile)}
 sort.Slice(next.Profiles,func(i,j int)bool{a,b:=next.Profiles[i].Key,next.Profiles[j].Key;if a.Bus!=b.Bus{return a.Bus<b.Bus};if a.ID!=b.ID{return a.ID<b.ID};if a.Extended!=b.Extended{return !a.Extended};return a.DLC<b.DLC})
 c.snapshot.Store(next)
 if err:=c.persist(next);err!=nil{log.Printf("Signal catalogue checkpoint failed (live decoding unaffected): %v",err);return}
 dirty=false;lastSavedDrops=c.dropped.Load()
 }
 ticker:=time.NewTicker(120*time.Second);defer ticker.Stop()
 batch:=0;started:=time.Now()
 for {
 select{case <-ctx.Done():c.accepting.Store(false);publish();return;default:}
 select{
 case <-ctx.Done():c.accepting.Store(false);publish();return
 case <-ticker.C:publish()
 case f:=<-c.queue:
 bus:=catalogueBus(f.key.Bus)
 if previous[bus]!=0&&f.sequence!=previous[bus]+1{epochs[bus]++}
 previous[bus]=f.sequence
 p:=profiles[f.key]
 if p==nil{if len(profiles)>=catalogueMaxProfiles{uncatalogued++;dirty=true;break};p=&catalogueProfile{Key:f.key};profiles[f.key]=p}
 p.observe(f,epochs[bus])
 if p.History==nil&&historyProfiles<catalogueHistoryMaxProfiles{p.History=&catalogueHistory{};historyProfiles++}
 if p.History!=nil{p.History.observe(f)}
 accepted++;dirty=true
 batch++
 if batch>=64{if time.Since(started)>2*time.Millisecond{select{case <-ctx.Done():c.accepting.Store(false);publish();return;case <-time.After(8*time.Millisecond):}};batch=0;started=time.Now()}
 }
 }
}

// Read-only local page of aggregate evidence. No raw frame payloads or
// timestamps are exposed to remote research providers by this endpoint.
type catalogueSummary struct{
 Key catalogueKey `json:"key"`
 Observations uint64 `json:"observations"`
 Comparisons uint64 `json:"comparisons"`
 MeanIntervalMS float64 `json:"mean_interval_ms"`
 MinIntervalMS float64 `json:"min_interval_ms"`
 MaxIntervalMS float64 `json:"max_interval_ms"`
 PayloadChanges uint64 `json:"payload_changes"`
 VariableMask string `json:"variable_mask"`
 Bytes []catalogueByte `json:"bytes"`
 ActiveBits []catalogueBitSummary `json:"active_bits"`
}
type catalogueBitSummary struct{
 Bit int `json:"bit"`
 Changes uint64 `json:"changes"`
 HighFraction float64 `json:"high_fraction"`
 CompletedHigh uint64 `json:"completed_high"`
 MeanHighMS float64 `json:"mean_high_ms"`
 MaxHighMS float64 `json:"max_high_ms"`
}
func(p *catalogueProfile) summary() catalogueSummary{
 s:=catalogueSummary{Key:p.Key,Observations:p.Observations,Comparisons:p.Comparisons,PayloadChanges:p.PayloadChanges,Bytes:p.Bytes[:p.Key.DLC],ActiveBits:[]catalogueBitSummary{}}
 if p.Intervals>0{s.MeanIntervalMS=float64(p.IntervalTotalNS)/float64(p.Intervals)/1e6;s.MinIntervalMS=float64(p.IntervalMinNS)/1e6;s.MaxIntervalMS=float64(p.IntervalMaxNS)/1e6}
 var mask uint64
 for i,b:=range p.Bits[:p.Key.DLC*8]{if b.Ones==0||b.Ones==p.Observations{continue};mask|=1<<uint(i);v:=catalogueBitSummary{Bit:i,Changes:b.Changes,HighFraction:float64(b.Ones)/float64(p.Observations),CompletedHigh:b.CompletedHigh,MaxHighMS:float64(b.HighMaxNS)/1e6};if b.CompletedHigh>0{v.MeanHighMS=float64(b.HighTotalNS)/float64(b.CompletedHigh)/1e6};s.ActiveBits=append(s.ActiveBits,v)}
 s.VariableMask=fmt.Sprintf("%016x",mask)
 return s
}
func(c *signalCatalogue) handle(w http.ResponseWriter,r *http.Request){
 networkHeaders(w)
 if !researchAdminLoopback(r){writeJSON(w,403,map[string]string{"error":"Local catalogue only"});return}
 if r.Method!=http.MethodGet{writeJSON(w,405,map[string]string{"error":"GET required"});return}
 if c==nil{writeJSON(w,503,map[string]string{"error":"Catalogue disabled"});return}
 d:=c.snapshot.Load();if d==nil{writeJSON(w,503,map[string]string{"error":"Catalogue initialising"});return}
 bus:=r.URL.Query().Get("bus");if bus!=""&&catalogueBus(bus)<0{writeJSON(w,400,map[string]string{"error":"Invalid bus"});return}
 mode:=r.URL.Query().Get("mode");if mode!=""&&mode!="rare"&&mode!="variable"{writeJSON(w,400,map[string]string{"error":"Invalid mode"});return}
 profiles:=make([]*catalogueProfile,0,len(d.Profiles))
 for i:=range d.Profiles{p:=&d.Profiles[i];if bus==""||bus==p.Key.Bus{profiles=append(profiles,p)}}
 // Cheap deterministic prioritisation. This is not signal identification.
 score:=func(p *catalogueProfile)float64{
 if p.Observations<10{return -1}
 if mode=="rare"{best:=0.0;for _,b:=range p.Bits[:p.Key.DLC*8]{if b.CompletedHigh==0||b.Changes==0{continue};f:=float64(b.Ones)/float64(p.Observations);if f<0.1{v:=float64(b.CompletedHigh)/(1+float64(b.Changes));if v>best{best=v}}};if best==0&&p.Intervals>0&&p.IntervalMaxNS>=uint64(5*time.Second){return 0.01};return best}
 var mask uint64;for i,b:=range p.Bits[:p.Key.DLC*8]{if b.Ones>0&&b.Ones<p.Observations{mask|=1<<uint(i)}};return float64(bits.OnesCount64(mask))
 }
 scores:=make(map[*catalogueProfile]float64,len(profiles));for _,p:=range profiles{scores[p]=score(p)}
 sort.SliceStable(profiles,func(i,j int)bool{return scores[profiles[i]]>scores[profiles[j]]})
 if len(profiles)>8{profiles=profiles[:8]}
 out:=make([]catalogueSummary,0,len(profiles));for _,p:=range profiles{out=append(out,p.summary())}
 writeJSON(w,200,map[string]any{"profiles":out,"total_profiles":len(d.Profiles),"observations":d.Accepted,"dropped":d.Dropped,"uncatalogued":d.Uncatalogued,"updated_at":d.UpdatedAt,"active":c.accepting.Load(),"queue_dropped_since_start":c.dropped.Load()})
}
