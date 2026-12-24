package main

import (
 "database/sql"
 "encoding/json"
 "math"
 "net/http"
 "net/http/httptest"
 "strings"
 "testing"
)

func TestDiagnosticCandidateDecoding(t *testing.T){
 cases:=[]struct{id string; payload []byte; want float64}{
  {"coolant",[]byte{0x62,0xF4,0x05,0x73},75},
  {"oil",[]byte{0x62,0xF4,0x5C,0x79},81},
  {"voltage",[]byte{0x62,0xF4,0x42,0x30,0x4B},12.363},
  {"distance",[]byte{0x62,0xF4,0x31,0x3A,0xD4},15060*.621371192237334},
  {"rpm",[]byte{0x62,0xF4,0x0C,0,0},0},
 }
 for _,tc:=range cases{
  for _,c:=range diagnosticCandidates{if c.ID==tc.id{
   got,err:=decodeDiagnosticReading(c,tc.payload)
   if err!=nil||math.Abs(got.Value-tc.want)>0.000001{t.Fatalf("%s: got %+v error %v",tc.id,got,err)}
   if _,err=decodeDiagnosticReading(c,[]byte{0x7F,0x22,0x31});err==nil{t.Fatal("negative response accepted")}
   if _,err=decodeDiagnosticReading(c,tc.payload[:len(tc.payload)-1]);err==nil{t.Fatal("short response accepted")}
  }}
 }
}

func TestDiagnosticConfirmationAndOverview(t *testing.T){
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close()
 db.SetMaxOpenConns(1)
 if err=initDiagnosticDiscoveries(db);err!=nil{t.Fatal(err)}
 a:=&App{db:db}
 post:=func(body string,want int){
  r:=httptest.NewRequest(http.MethodPost,"/api/discoveries/diagnostic",strings.NewReader(body))
  w:=httptest.NewRecorder();a.handleDiagnosticDiscoveries(w,r)
  if w.Code!=want{t.Fatalf("got %d: %s",w.Code,w.Body.String())}
 }
 post(`{"id":"coolant","action":"confirm","overview":true}`,409)
 a.diagnostics.samples=map[string]diagnosticReading{"coolant":{Value:75,Raw:"62F40573",At:"2026-12-24T12:00:00Z"}}
 post(`{"id":"coolant","action":"confirm","overview":true}`,200)
 post(`{"id":"coolant","action":"visibility","overview":false}`,200)
 b:=&App{db:db}
 w:=httptest.NewRecorder();b.handleDiagnosticDiscoveries(w,httptest.NewRequest(http.MethodGet,"/api/discoveries/diagnostic",nil))
 if w.Code!=200{t.Fatal(w.Body.String())}
 var entries []diagnosticEntry
 if err=json.Unmarshal(w.Body.Bytes(),&entries);err!=nil{t.Fatal(err)}
 for _,e:=range entries{if e.ID=="coolant"{if !e.Saved||e.Overview||e.Reading==nil||e.Reading.Value!=75{t.Fatalf("wrong persisted entry %+v",e)};return}}
 t.Fatal("saved candidate missing")
}
