package main

import (
 "crypto/rand"
 "encoding/hex"
 "encoding/json"
 "net"
 "net/http"
 "sync"
 "time"
)

type placeDraft struct {
 place interestingPlace
 expires time.Time
 saved bool
}
var placeDrafts = struct{sync.Mutex; items map[string]placeDraft}{items:make(map[string]placeDraft)}

func(a *App) handlePlaceDraft(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 fail:=func(code int,msg string){writeJSON(w,code,map[string]string{"error":msg})}
 host,_,err:=net.SplitHostPort(r.RemoteAddr)
 ip:=net.ParseIP(host)
 if err!=nil||ip==nil||(!ip.IsLoopback()&&(!ip.IsPrivate()||r.Header.Get("X-CAN-Intelligence-Client")!="headunit"||r.Header.Get("Origin")!="")){fail(403,"Local head unit only");return}
 if r.Method!="POST"{fail(405,"POST required");return}
 var req struct{Action string `json:"action"`; Token string `json:"token"`; Note string `json:"note"`}
 if err=json.NewDecoder(http.MaxBytesReader(w,r.Body,16384)).Decode(&req);err!=nil||len(req.Note)>8000{fail(400,"Invalid place request");return}
 placeDrafts.Lock();defer placeDrafts.Unlock()
 now:=time.Now()
 for k,v:=range placeDrafts.items{if now.After(v.expires){delete(placeDrafts.items,k)}}
 if req.Action=="capture"{
  if a.capture==nil{fail(503,"GPS unavailable");return}
  p,ok:=a.capture.freshGPSPosition(now);if !ok{fail(503,"No fresh GPS position");return}
  if len(placeDrafts.items)>=128{fail(429,"Too many pending places");return}
  var random [24]byte
  if _,err=rand.Read(random[:]);err!=nil{fail(500,"Could not create draft");return}
  token:=hex.EncodeToString(random[:])
  place:=interestingPlace{SavedAt:now.UTC().Format(time.RFC3339Nano),Latitude:p.latitude,Longitude:p.longitude}
  placeDrafts.items[token]=placeDraft{place:place,expires:now.Add(15*time.Minute)}
  writeJSON(w,200,map[string]interface{}{"token":token,"place":place});return
 }
 d,ok:=placeDrafts.items[req.Token]
 if !ok{fail(409,"Location capture expired; open Save place again");return}
 if req.Action=="dismiss"{if !d.saved{delete(placeDrafts.items,req.Token)};writeJSON(w,200,map[string]bool{"dismissed":true});return}
 if req.Action!="save"{fail(400,"Unknown place action");return}
 if d.saved{writeJSON(w,200,d.place);return}
 tx,err:=a.db.BeginTx(r.Context(),nil);if err!=nil{fail(500,"Could not save place");return}
 defer tx.Rollback()
 p:=d.place;p.Note=req.Note
 res,err:=tx.ExecContext(r.Context(),"INSERT INTO interesting_places(saved_at,latitude,longitude) VALUES(?,?,?)",p.SavedAt,p.Latitude,p.Longitude)
 if err!=nil{fail(500,"Could not save place");return}
 p.ID,err=res.LastInsertId();if err!=nil{fail(500,"Could not save place");return}
 if _,err=tx.ExecContext(r.Context(),"INSERT INTO interesting_place_notes(place_id,note) VALUES(?,?)",p.ID,p.Note);err!=nil{fail(500,"Could not save note");return}
 if err=tx.Commit();err!=nil{fail(500,"Could not commit place");return}
 d.saved=true;d.place=p;placeDrafts.items[req.Token]=d
 writeJSON(w,201,p)
}
