package main

import (
 _ "embed"
 "encoding/json"
 "io"
 "net/http"
 "os"
 "os/exec"
 "path/filepath"
 "regexp"
 "runtime/debug"
 "sync"
)

var otaLock sync.Mutex
var otaRevision=regexp.MustCompile("^[a-f0-9]{40}$")
const otaStateDir="/var/lib/can-ota"
func otaInstalledVersion()string{
 if info,ok:=debug.ReadBuildInfo();ok{for _,s:=range info.Settings{if s.Key=="vcs.revision"&&otaRevision.MatchString(s.Value){return s.Value}}}
 return ""
}
func otaActive()bool{
 for _,unit:=range []string{"can-ota@check.service","can-ota@download.service","can-ota@install.service","can-ota@scheduled.service","can-ota@cancel.service"}{
  out,e:=exec.Command("/usr/bin/systemctl","show","-p","ActiveState","--value",unit).Output()
  if e!=nil{return true}
  switch string(out){case "inactive\n","failed\n":default:return true}
 }
 return false
}
func otaStatus()map[string]any{
 s:=map[string]any{"state":"idle","message":"Check for updates","installed":otaInstalledVersion(),"installed_version":applicationVersion(),"installed_changes":otaInstalledChanges()}
 if raw,err:=os.ReadFile(filepath.Join(otaStateDir,"status.json"));err==nil&&len(raw)<8192{
  var saved map[string]any
  if json.Unmarshal(raw,&saved)==nil{for _,k:=range []string{"state","message","available","detail","progress"}{if v,ok:=saved[k];ok{s[k]=v}}}
 }
 if _,e:=os.Stat("/usr/local/libexec/can-ota");e!=nil{s["state"]="unavailable";s["message"]="OTA helper not installed";s["busy"]=false;return s}
 s["busy"]=otaActive()
 return s
}
func handleOTAMaintenance(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodGet{writeJSON(w,405,map[string]string{"error":"GET required"});return}
 active:=false
 var progress any
 var message string
 if raw,e:=os.ReadFile(filepath.Join(otaStateDir,"status.json"));e==nil&&len(raw)<8192{var s struct{State string; Progress any; Message string};if json.Unmarshal(raw,&s)==nil{active=s.State=="installing"&&otaActive();if active{progress=s.Progress;message=s.Message}}}
 writeJSON(w,200,map[string]any{"installing":active,"progress":progress,"message":message})
}
func otaAccess(r *http.Request)bool{
 return researchAdminLoopback(r)||hotspotRequest(r)||upstreamSettingsRequest(r)
}
func handleOTA(w http.ResponseWriter,r *http.Request){
 networkHeaders(w)
 if !otaAccess(r){writeJSON(w,403,map[string]string{"error":"Connect directly to MileagePi or the same Wi-Fi network"});return}
 otaLock.Lock();defer otaLock.Unlock()
 if r.Method==http.MethodGet{s:=otaStatus();s["authorised"]=true;writeJSON(w,200,s);return}
 if r.Method!=http.MethodPost||r.Header.Get("X-OTA-Control")!="1"||!networkOriginOK(r)||r.Header.Get("Content-Type")!="application/json"{writeJSON(w,403,map[string]string{"error":"Invalid update request"});return}
 var request struct{Action string `json:"action"`;Revision string `json:"revision"`}
 d:=json.NewDecoder(http.MaxBytesReader(w,r.Body,1024));d.DisallowUnknownFields()
 if d.Decode(&request)!=nil||d.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 if request.Action!="check"&&request.Action!="download"&&request.Action!="install"&&request.Action!="cancel"{writeJSON(w,400,map[string]string{"error":"Unknown update operation"});return}
 if _,e:=os.Stat("/usr/local/libexec/can-ota");e!=nil||otaActive(){writeJSON(w,409,map[string]string{"error":"Updater unavailable or busy"});return}
 if request.Action=="download"{
  if !otaRevision.MatchString(request.Revision){writeJSON(w,400,map[string]string{"error":"Select a verified release"});return}
  s:=otaStatus();a,ok:=s["available"].(map[string]any)
  if !ok||s["state"]!="available"||a["revision"]!=request.Revision{writeJSON(w,409,map[string]string{"error":"Check for updates first"});return}
  data,_:=json.Marshal(map[string]string{"revision":request.Revision})
  f,e:=os.CreateTemp(otaStateDir,"request-");if e!=nil{writeJSON(w,503,map[string]string{"error":"OTA storage unavailable"});return}
  defer os.Remove(f.Name())
  _,e=f.Write(data);if e==nil{e=f.Sync()};closeErr:=f.Close()
  if e!=nil||closeErr!=nil||os.Rename(f.Name(),filepath.Join(otaStateDir,"request.json"))!=nil{writeJSON(w,503,map[string]string{"error":"Could not queue update"});return}
 }else if request.Revision!=""{writeJSON(w,400,map[string]string{"error":"Unexpected revision"});return}
 if e:=exec.Command("/usr/bin/systemctl","start","--no-block","can-ota@"+request.Action+".service").Run();e!=nil{writeJSON(w,503,map[string]string{"error":"Could not start update service"});return}
 writeJSON(w,202,map[string]string{"state":"queued"})
}

//go:embed RELEASE_NOTES.json
var otaReleaseNotesJSON []byte

func otaInstalledChanges()[]string{
 var v struct{Version string `json:"version"`;Changes []string `json:"changes"`}
 if json.Unmarshal(otaReleaseNotesJSON,&v)!=nil||v.Version!=applicationVersion(){return nil}
 return v.Changes
}
