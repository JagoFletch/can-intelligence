package main

import (
 "net/http/httptest"
 "testing"
)

func TestOTARejectsUnrelatedPeer(t *testing.T){
 r:=httptest.NewRequest("GET","http://192.168.0.30:8090/api/ota",nil)
 r.RemoteAddr="203.0.113.20:12345"
 r.Header.Set("X-Forwarded-For","127.0.0.1")
 w:=httptest.NewRecorder()
 handleOTA(w,r)
 if w.Code!=403{t.Fatalf("unexpected HTTP status %d",w.Code)}
}

func TestOTARejectsCrossOrigin(t *testing.T){
 r:=httptest.NewRequest("POST","http://127.0.0.1:8090/api/ota",nil)
 r.RemoteAddr="127.0.0.1:12345"
 r.Header.Set("Origin","http://example.com")
 r.Header.Set("X-OTA-Control","1")
 r.Header.Set("Content-Type","application/json")
 w:=httptest.NewRecorder();handleOTA(w,r)
 if w.Code!=403{t.Fatalf("unexpected HTTP status %d",w.Code)}
}
