package main
import (
 "context"
 "net"
 "net/http"
 "net/http/httptest"
 "testing"
)
func TestHotspotNetworkManagementBoundary(t *testing.T) {
 r:=httptest.NewRequest("POST","http://192.168.50.1:8090/api/network/manage",nil)
 r.RemoteAddr="192.168.50.20:12345"
 r=r.WithContext(context.WithValue(r.Context(),http.LocalAddrContextKey,&net.TCPAddr{IP:net.ParseIP("192.168.50.1"),Port:8090}))
 r.Header.Set("Origin","http://192.168.50.1:8090")
 if !hotspotRequest(r)||!networkOriginOK(r){t.Fatal("direct hotspot request rejected")}
 r.Header.Set("Origin","http://evil.example")
 if networkOriginOK(r){t.Fatal("cross-origin request accepted")}
 r.RemoteAddr="192.168.1.20:12345"
 r.Header.Set("X-Forwarded-For","192.168.50.20")
 if hotspotRequest(r){t.Fatal("upstream request accepted")}
 r.RemoteAddr="192.168.50.20:12345"
 r=r.WithContext(context.WithValue(r.Context(),http.LocalAddrContextKey,&net.TCPAddr{IP:net.ParseIP("192.168.1.112"),Port:8090}))
 if hotspotRequest(r){t.Fatal("wrong local address accepted")}
}

func TestUpstreamSettingsSubnet(t *testing.T) {
 for _,tc:=range []struct{peer,host,cidr string;want bool}{
  {"192.168.1.20","192.168.1.112","192.168.1.112/24",true},
  {"192.168.2.20","192.168.1.112","192.168.1.112/24",false},
  {"192.168.1.20","192.168.50.1","192.168.1.112/24",false},
  {"8.8.8.8","192.168.1.112","192.168.1.112/24",false},
  {"fe80::1","192.168.1.112","192.168.1.112/24",false},
  {"169.254.10.2","169.254.10.1","169.254.10.1/16",false},
  {"invalid","192.168.1.112","192.168.1.112/24",false},
 } {
  if got:=upstreamSubnetMatch(tc.peer,tc.host,tc.cidr);got!=tc.want{
   t.Errorf("upstreamSubnetMatch(%q,%q,%q) = %v; want %v",tc.peer,tc.host,tc.cidr,got,tc.want)
  }
 }
}
