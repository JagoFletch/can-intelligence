package main

// Bounded, sampled history supplements the lifetime catalogue. No receiver-side
// work is added. Sample counts are not raw-frame counts; gaps are not filled.
const catalogueHistoryMaxProfiles = 256
const catalogueHistoryHours = 24
const catalogueHistoryTransitions = 64
const catalogueHistorySecond = int64(1000000000)
const catalogueHistoryHour = 3600 * catalogueHistorySecond

type catalogueHistorySample struct {
 NS int64 `json:"ns"`
 Data [8]byte `json:"data"`
}
type catalogueHistoryHourBucket struct {
 Hour int64 `json:"hour"`
 Samples uint64 `json:"samples"`
 Min [8]byte `json:"min"`
 Max [8]byte `json:"max"`
 First [8]byte `json:"first"`
 Last [8]byte `json:"last"`
}
type catalogueHistory struct {
 Samples uint64 `json:"samples"`
 FirstNS int64 `json:"first_ns"`
 Last catalogueHistorySample `json:"last"`
 // Exact histogram of the sampled frames, not all received frames.
 Histogram [8][256]uint64 `json:"histogram"`
 Hours [catalogueHistoryHours]catalogueHistoryHourBucket `json:"hours"`
 Transitions [catalogueHistoryTransitions]catalogueHistorySample `json:"transitions"`
 TransitionCount uint64 `json:"transition_count"`
}
func(h *catalogueHistory) valid()bool{
 if h.Samples==0{return h.FirstNS==0&&h.Last.NS==0&&h.TransitionCount==0}
 return h.FirstNS>0&&h.Last.NS>=h.FirstNS&&h.TransitionCount<=h.Samples
}
func(h *catalogueHistory) observe(f catalogueFrame){
 if f.timestamp<=0||f.timestamp<=h.Last.NS{return}
 if h.Samples>0&&f.timestamp-h.Last.NS<catalogueHistorySecond{return}
 if h.Samples==0{h.FirstNS=f.timestamp}
 hour:=f.timestamp/catalogueHistoryHour
 b:=&h.Hours[hour%catalogueHistoryHours]
 if b.Samples==0||b.Hour!=hour{
  *b=catalogueHistoryHourBucket{Hour:hour,Min:f.data,Max:f.data,First:f.data}
 }
 b.Samples++;b.Last=f.data
 for i:=0;i<f.key.DLC;i++{
  v:=f.data[i];h.Histogram[i][v]++
  if v<b.Min[i]{b.Min[i]=v};if v>b.Max[i]{b.Max[i]=v}
 }
 if h.Samples==0||h.Last.Data!=f.data{
  h.Transitions[h.TransitionCount%catalogueHistoryTransitions]=catalogueHistorySample{NS:f.timestamp,Data:f.data}
  h.TransitionCount++
 }
 h.Last=catalogueHistorySample{NS:f.timestamp,Data:f.data};h.Samples++
}
