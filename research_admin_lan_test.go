package main
import("net/http/httptest";"testing")
func TestResearchAdminLANRejectsUnsafeRequests(t *testing.T){
 for _,v:=range []struct{remote,host,origin,forward string}{
 {"203.0.113.10:1234","mileagepi.local:8090","http://mileagepi.local:8090",""},
 {"127.0.0.1:1234","evil.example:8090","http://evil.example:8090",""},
 {"127.0.0.1:1234","mileagepi.local:8090","http://evil.example",""},
 {"127.0.0.1:1234","mileagepi.local:8090","http://mileagepi.local:8090","proxy"},
 }{r:=httptest.NewRequest("POST","http://"+v.host+"/api/research/provider",nil);r.RemoteAddr=v.remote;r.Header.Set("Origin",v.origin);r.Header.Set("Forwarded",v.forward);if researchAdminLAN(r){t.Fatal("unsafe request accepted")}}
 r:=httptest.NewRequest("POST","http://mileagepi.local:8090/api/research/provider",nil);r.RemoteAddr="127.0.0.1:1234";r.Header.Set("Origin","http://mileagepi.local:8090");if !researchAdminLAN(r){t.Fatal("local same-origin request rejected")}
}
