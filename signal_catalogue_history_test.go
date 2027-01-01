package main
import "testing"
func TestCatalogueHistorySamplingAndBounds(t *testing.T){
 h:=&catalogueHistory{}
 f:=catalogueFrame{key:catalogueKey{Bus:"can0",ID:1,DLC:1},timestamp:catalogueHistorySecond}
 f.data[0]=67;h.observe(f)
 f.timestamp+=1;f.data[0]=68;h.observe(f)
 if h.Samples!=1||h.Histogram[0][68]!=0{t.Fatal("sampling cadence")}
 f.timestamp=2*catalogueHistorySecond;h.observe(f)
 if h.Samples!=2||h.Histogram[0][67]!=1||h.Histogram[0][68]!=1||h.TransitionCount!=2{t.Fatal("distribution")}
 for i:=int64(1);i<=30;i++{f.timestamp=i*catalogueHistoryHour;f.data[0]=byte(i);h.observe(f)}
 if h.Hours[0].Hour!=24||h.Hours[6].Hour!=30||!h.valid(){t.Fatal("hour ring")}
 for i:=int64(1);i<=100;i++{f.timestamp=30*catalogueHistoryHour+i*catalogueHistorySecond;f.data[0]=byte(i);h.observe(f)}
 if h.TransitionCount<=catalogueHistoryTransitions||len(h.Transitions)!=catalogueHistoryTransitions{t.Fatal("transition ring")}
 before:=h.Samples;f.timestamp=1;h.observe(f);if h.Samples!=before{t.Fatal("out-of-order sample")}
}
