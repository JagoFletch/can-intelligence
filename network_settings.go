package main

import (
 "context"
 "embed"
 "encoding/json"
 "io"
 "net"
 "net/http"
 "net/url"
 "os"
 "os/exec"
 "strings"
 "sync"
 "time"
)

//go:embed web/network-settings.html
var networkSettingsFS embed.FS
var networkSettingsLock sync.Mutex

// Only direct connections to the secured, local hotspot may administer
// saved networks. Do not trust proxy or forwarded headers. Require same-origin
// JSON POSTs to prevent drive-by forms and cross-origin browser requests.
func hotspotRequest(r *http.Request) bool {
 peer, _, err := net.SplitHostPort(r.RemoteAddr)
 if err != nil { return false }
 addr := net.ParseIP(peer).To4()
 if addr == nil || addr[0]!=192 || addr[1]!=168 || addr[2]!=50 || addr[3]<10 || addr[3]>100 { return false }
 local, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
 if !ok { return false }
 host, port, err := net.SplitHostPort(local.String())
 return err==nil && host=="192.168.50.1" && port=="8090" && r.Host=="192.168.50.1:8090"
}

// Upstream clients may view settings only when directly on wlan0's
// current IPv4 subnet. Never use forwarded headers or arbitrary Host values.
func upstreamSettingsRequest(r *http.Request) bool {
 peer,_,err:=net.SplitHostPort(r.RemoteAddr)
 if err!=nil {return false}
 local,ok:=r.Context().Value(http.LocalAddrContextKey).(net.Addr)
 if !ok {return false}
 host,port,err:=net.SplitHostPort(local.String())
 if err!=nil || port!="8090" || r.Host!=net.JoinHostPort(host,port) {return false}
 iface,err:=net.InterfaceByName("wlan0")
 if err!=nil || iface.Flags&net.FlagUp==0 {return false}
 addresses,err:=iface.Addrs()
 if err!=nil {return false}
 for _,address:=range addresses {
  if upstreamSubnetMatch(peer,host,address.String()) {return true}
 }
 return false
}

func upstreamSubnetMatch(peer,host,cidr string) bool {
 ip,subnet,err:=net.ParseCIDR(cidr)
 remote:=net.ParseIP(peer)
 local:=net.ParseIP(host)
 return err==nil && ip.To4()!=nil && remote.To4()!=nil && local.To4()!=nil &&
  ip.Equal(local) && !ip.IsLinkLocalUnicast() && subnet.Contains(remote)
}

func networkOriginOK(r *http.Request) bool {
 origin, err := url.Parse(r.Header.Get("Origin"))
 return err==nil && origin.Scheme=="http" && origin.Host==r.Host &&
 origin.User==nil && origin.Path=="" && origin.RawQuery=="" && origin.Fragment==""
}

func networkHeaders(w http.ResponseWriter) {
 w.Header().Set("Cache-Control","no-store")
 w.Header().Set("X-Content-Type-Options","nosniff")
 w.Header().Set("X-Frame-Options","DENY")
 w.Header().Set("Referrer-Policy","no-referrer")
}

func (a *App) handleNetworkSettings(w http.ResponseWriter,r *http.Request) {
 networkHeaders(w)
 if !hotspotRequest(r) && !upstreamSettingsRequest(r) && !researchAdminLoopback(r) { http.Error(w,"Connect directly to MileagePi or the same upstream Wi-Fi network",http.StatusForbidden); return }
 if r.Method!=http.MethodGet { w.Header().Set("Allow","GET"); http.Error(w,"GET required",405);return }
 body,err:=networkSettingsFS.ReadFile("web/network-settings.html")
 if err!=nil {http.Error(w,"Settings unavailable",500);return}
 w.Header().Set("Content-Type","text/html; charset=utf-8")
 w.Header().Set("Content-Security-Policy","default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
 _,_=w.Write(body)
}

func (a *App) handleNetworkStatus(w http.ResponseWriter,r *http.Request) {
 networkHeaders(w)
 if r.Method!=http.MethodGet {w.Header().Set("Allow","GET");http.Error(w,"GET required",405);return}
 raw,err:=os.ReadFile("/run/mileage-network-status.json")
 var s struct{ UpdatedAt float64 `json:"updated_at"`; Mode string `json:"mode"`; WiFi struct{ State, SSID string } `json:"wifi"`; Hotspot struct{ State, SSID string; Channel int } `json:"hotspot"` }
 if err!=nil || json.Unmarshal(raw,&s)!=nil || s.UpdatedAt<=0 || float64(time.Now().Unix())-s.UpdatedAt>30 || s.UpdatedAt>float64(time.Now().Unix())+2 {
  writeJSON(w,503,map[string]string{"error":"Network controller unavailable"});return
 }
 if !hotspotRequest(r) && !upstreamSettingsRequest(r) { // No SSIDs exposed to unrelated clients.
  writeJSON(w,200,map[string]interface{}{"mode":s.Mode,"wifi":map[string]string{"state":s.WiFi.State},"hotspot":map[string]string{"state":s.Hotspot.State}});return
 }
 var result map[string]interface{}
 if json.Unmarshal(raw,&result)!=nil {writeJSON(w,503,map[string]string{"error":"Network status unavailable"});return}
 result["can_manage"]=hotspotRequest(r)
 result["addresses"]=map[string][]string{"wifi":guiAddresses("wlan0"),"hotspot":guiAddresses("wlan1")}
 writeJSON(w,200,result)
}

// Return current IPv4 interface addresses, never a guessed DHCP address.
func guiAddresses(name string) []string {
 urls:=[]string{}
 iface,err:=net.InterfaceByName(name)
 if err!=nil || iface.Flags&net.FlagUp==0 {return urls}
 addresses,err:=iface.Addrs()
 if err!=nil {return urls}
 for _,address:=range addresses {
  ip,_,err:=net.ParseCIDR(address.String())
  if err==nil && ip.To4()!=nil && ip.IsGlobalUnicast() && !ip.IsLinkLocalUnicast() {
   urls=append(urls,"http://"+net.JoinHostPort(ip.String(),"8090")+"/")
  }
 }
 return urls
}

type networkRequest struct {
 Action string `json:"action"`
 UUID string `json:"uuid"`
 SSID string `json:"ssid"`
 Password string `json:"password"`
 Security string `json:"security"`
 Hidden bool `json:"hidden"`
 Priority int `json:"priority"`
}

func (a *App) handleNetworkManagement(w http.ResponseWriter,r *http.Request) {
 networkHeaders(w)
 if !hotspotRequest(r) && !upstreamSettingsRequest(r) {writeJSON(w,403,map[string]string{"error":"Join MileagePi to manage networks"});return}
 if r.Method!=http.MethodPost {w.Header().Set("Allow","POST");writeJSON(w,405,map[string]string{"error":"POST required"});return}
 if !networkOriginOK(r) || strings.Split(r.Header.Get("Content-Type"),";")[0]!="application/json" {writeJSON(w,403,map[string]string{"error":"Same-origin JSON required"});return}
 r.Body=http.MaxBytesReader(w,r.Body,4096)
 var req networkRequest
 d:=json.NewDecoder(r.Body);d.DisallowUnknownFields()
 if d.Decode(&req)!=nil || d.Decode(new(interface{}))!=io.EOF {writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 if !hotspotRequest(r) && req.Action!="list" && req.Action!="scan" {writeJSON(w,403,map[string]string{"error":"Join MileagePi to change saved networks"});return}
 if !networkSettingsLock.TryLock(){writeJSON(w,409,map[string]string{"error":"Another network operation is running"});return}
 defer networkSettingsLock.Unlock()
 // Send the request through stdin, not argv, logs or the URL.
 raw,err:=json.Marshal(req)
 if err!=nil {writeJSON(w,400,map[string]string{"error":"Invalid request"});return}
 ctx,cancel:=context.WithTimeout(r.Context(),35*time.Second);defer cancel()
 cmd:=exec.CommandContext(ctx,"/usr/local/sbin/mileage-network-settings")
 cmd.Stdin=strings.NewReader(string(raw))
 out,err:=cmd.Output()
 if err!=nil || !json.Valid(out){writeJSON(w,503,map[string]string{"error":"Network operation unavailable"});return}
 w.Header().Set("Content-Type","application/json")
 _,_=w.Write(out)
}

