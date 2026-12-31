package main

import (
 "net/http/httptest"
 "strings"
 "testing"
)

func TestOTAKeyMatches(t *testing.T){
 key:=strings.Repeat("a",64)
 for _,tc:=range []struct{expected,provided string;want bool}{
 {key,key,true},{key,strings.Repeat("b",64),false},{key,"",false},{"","",false},{"short","short",false},{key,key+"a",false},
 }{if otaKeyMatches(tc.expected,tc.provided)!=tc.want{t.Fatal("unexpected key validation")}}
}
func TestOTARejectsUnrelatedPeer(t *testing.T){
 r:=httptest.NewRequest("GET","http://192.168.0.30:8090/api/ota",nil)
 r.RemoteAddr="203.0.113.20:12345"
 r.Header.Set("X-Forwarded-For","127.0.0.1")
 w:=httptest.NewRecorder()
 handleOTA(w,r)
 if w.Code!=403{t.Fatalf("unexpected HTTP status %d",w.Code)}
}
