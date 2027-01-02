package main

import ("sync";"time";"fmt";"log";"net/http";"net";"syscall";"unsafe";"errors")

// BCMii diagnostic reads, deliberately on demand so a parked vehicle is not
// periodically woken. Values remain timestamped last-known readings.
type batteryDiagnosticState struct {
 mu sync.Mutex
 running bool
 lastAttempt time.Time
 values map[uint16]batteryDiagnosticSample
 status string
}
type batteryDiagnosticSample struct { value float64; at time.Time }
type batteryParameter struct { did uint16; id,name,unit string; precision int }
var batteryParameters = []batteryParameter{
 {0xEF5E,"starter_battery_soc","Starter battery","%",0},
 {0xEF27,"starter_battery_voltage_1","Starter battery voltage 1","V",2},
 {0xEF28,"starter_battery_voltage_2","Starter battery voltage 2","V",2},
 {0xEFCD,"starter_battery_soc_status","Battery SoC status (raw)","raw",0},
}
func (b *batteryDiagnosticState) readings(now time.Time) []liveSignalReading {
 b.mu.Lock(); defer b.mu.Unlock()
 out:=make([]liveSignalReading,0,len(batteryParameters))
 for _,p:=range batteryParameters {
  r:=liveSignalReading{liveSignalDefinition:liveSignalDefinition{ID:p.id,Name:p.name,Unit:p.unit,Precision:p.precision,Confidence:fmt.Sprintf("FORScan USB capture DID 0x%04X; Pi response and ignition-off availability unverified",p.did),Sources:[]liveSignalSource{{Interface:"can0",CANID:0x72E}}},State:"unavailable"}
  if sample,ok:=b.values[p.did];ok {v:=sample.value;r.Value=&v;r.UpdatedAt=sample.at.UTC().Format(time.RFC3339Nano);r.Source="BCMii";r.State="last known";if now.Sub(sample.at)<=30*time.Second{r.State="live"}}
  if b.running {r.State="reading"} else if b.status!="" {r.State=b.status}
  out=append(out,r)
 }
 return out
}
func (a *App) handleBatteryRefresh(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if r.Method==http.MethodGet {a.battery.writeTaskStatus(w);return}
 if r.Method!=http.MethodPost {w.Header().Set("Allow","GET, POST");writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"POST required"});return}
 if otaInstalling(){writeJSON(w,http.StatusConflict,map[string]string{"error":"Update maintenance active"});return}
 if a.capture==nil {writeJSON(w,http.StatusServiceUnavailable,map[string]string{"error":"CAN receiver unavailable"});return}
 b:=&a.battery;b.mu.Lock()
 if b.running||time.Since(b.lastAttempt)<30*time.Second {b.mu.Unlock();writeJSON(w,http.StatusConflict,map[string]string{"error":"Battery refresh already running or cooling down (30 seconds)"});return}
 b.running=true;b.lastAttempt=time.Now();b.status="";b.mu.Unlock()
 go a.readBatteryDiagnostics()
 writeJSON(w,http.StatusAccepted,map[string]string{"status":"Reading battery"})
}
func (a *App) readBatteryDiagnostics(){
 b:=&a.battery
 var resultErr error
 defer func(){b.mu.Lock();defer b.mu.Unlock();b.running=false;if resultErr!=nil{b.status="Last read failed: "+resultErr.Error();log.Printf("Battery diagnostics: %v",resultErr)}}()
 if otaInstalling(){resultErr=fmt.Errorf("Update maintenance active");return}
 if !canControlMutex.TryLock(){resultErr=fmt.Errorf("CAN control busy");return};defer canControlMutex.Unlock()
 _,recording:=a.capture.receiveTotals()
 if recording{resultErr=fmt.Errorf("recording active; try after recording");return}
 source,err:=selectedCaptureSource()
 if err!=nil||source.networkType!="physical"||source.interfaceName!="can0"{resultErr=fmt.Errorf("physical HS-CAN unavailable");return}
 if !canAdapterPresent()||!canInterfacePresent()||!canInterfaceUp()||!canDetailsAreSafe(canInterfaceDetails()){resultErr=fmt.Errorf("verified listen-only HS-CAN unavailable");return}
 wasRunning:=a.capture.getStatusForInterface("can0").Running
 if wasRunning{
  if err=a.capture.stopAndWaitInterface("can0");err!=nil{resultErr=err;return}
  defer func(){if err:=ensureAutomaticCaptureSource(source);err!=nil{resultErr=fmt.Errorf("receiver restoration: %w",err);return};if err:=a.capture.startSource(source);err!=nil{resultErr=fmt.Errorf("receiver restart: %w",err)}}()
 }
 // Restore passive mode even if enabling transmission or socket setup fails.
 defer func(){if err:=setCANListenOnly(automaticHSCanBitrate,true);err!=nil{resultErr=fmt.Errorf("listen-only restoration failed: %w",err)}}()
 if err=setCANListenOnly(automaticHSCanBitrate,false);err!=nil{resultErr=err;return}
 fd,err:=openBatteryDiagnosticSocket();if err!=nil{resultErr=err;return};defer syscall.Close(fd)
 for _,p:=range batteryParameters{
  current,e:=selectedCaptureSource();if e!=nil||current.networkType!="physical"||current.interfaceName!="can0"{resultErr=fmt.Errorf("CAN mode changed");return}
  v,e:=readBatteryDID(fd,p.did);if e!=nil{resultErr=e;return}
  b.mu.Lock();if b.values==nil{b.values=make(map[uint16]batteryDiagnosticSample)};b.values[p.did]=batteryDiagnosticSample{value:v,at:time.Now()};b.mu.Unlock()
 }
}
func openBatteryDiagnosticSocket()(int,error){
 iface,err:=net.InterfaceByName("can0");if err!=nil{return -1,err}
 fd,err:=syscall.Socket(canAddressFamily,syscall.SOCK_DGRAM,canProtocolISOTP);if err!=nil{return -1,err}
 fail:=func(e error)(int,error){syscall.Close(fd);return -1,e}
 if err=syscall.SetsockoptString(fd,106,1,"\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00");err!=nil{return fail(err)}
 addr:=sockaddrCANISOTP{Family:canAddressFamily,Ifindex:int32(iface.Index),RxID:0x72E,TxID:0x726}
 _,_,errno:=syscall.Syscall(syscall.SYS_BIND,uintptr(fd),uintptr(unsafe.Pointer(&addr)),unsafe.Sizeof(addr));if errno!=0{return fail(errno)}
 for _,opt:=range []int{syscall.SO_RCVTIMEO,syscall.SO_SNDTIMEO}{if err=syscall.SetsockoptTimeval(fd,syscall.SOL_SOCKET,opt,&syscall.Timeval{Usec:150000});err!=nil{return fail(err)}}
 return fd,nil
}
func readBatteryDID(fd int,did uint16)(float64,error){
 req:=[]byte{0x22,byte(did>>8),byte(did)}
 n,err:=syscall.Write(fd,req);if err!=nil{return 0,err};if n!=len(req){return 0,fmt.Errorf("short battery request")}
 deadline:=time.Now().Add(450*time.Millisecond)
 buf:=make([]byte,64)
 for time.Now().Before(deadline){
  n,e:=syscall.Read(fd,buf)
  if e!=nil{if errors.Is(e,syscall.EAGAIN)||errors.Is(e,syscall.EINTR){continue};return 0,e}
  if n>=3&&buf[0]==0x7F&&buf[1]==0x22 {if buf[2]==0x78{continue};return 0,fmt.Errorf("BCMii NRC 0x%02X",buf[2])}
  if n<3||buf[0]!=0x62||buf[1]!=req[1]||buf[2]!=req[2]{continue}
  switch did{
  case 0xEF5E:if n==4&&buf[3]<=100{return float64(buf[3]),nil}
  case 0xEF27,0xEF28:if n==5{v:=float64(uint16(buf[3])<<8|uint16(buf[4]))/16;if v>=0&&v<=20{return v,nil}}
  case 0xEFCD:if n==4{return float64(buf[3]),nil}
  }
  return 0,fmt.Errorf("invalid BCMii response for DID 0x%04X",did)
 }
 return 0,fmt.Errorf("no BCMii response for DID 0x%04X",did)
}

// Expose only the existing in-memory diagnostic result. GET never wakes the van.
func(b *batteryDiagnosticState) writeTaskStatus(w http.ResponseWriter){
 b.mu.Lock();defer b.mu.Unlock()
 sample,ok:=b.values[0xEF5E]
 out:=map[string]any{"running":b.running,"completed":ok,"status":b.status,"retry_after_seconds":0}
 if !b.lastAttempt.IsZero(){if seconds:=int((30*time.Second-time.Since(b.lastAttempt)+time.Second-1)/time.Second);seconds>0{out["retry_after_seconds"]=seconds}}
 if ok{out["soc"]=sample.value;out["read_at"]=sample.at.UTC().Format(time.RFC3339Nano)}
 writeJSON(w,http.StatusOK,out)
}
