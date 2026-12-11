package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func completedActiveFieldSession(t *testing.T) *App {
	t.Helper()
	app:=newActivitySessionTestApp(t)
	start:=httptest.NewRequest(http.MethodPost,"/api/activity-sessions/start",nil)
	res:=httptest.NewRecorder();app.handleActivitySessionStart(res,start)
	if res.Code!=http.StatusOK{t.Fatalf("start session: %d %s",res.Code,res.Body.String())}
	_,err:=app.db.Exec(`INSERT INTO can_frames
		(id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data)
		VALUES
		(2,1,'2026-12-11T00:00:01Z','vcan0',291,0,0,0,1,X'00'),
		(3,1,'2026-12-11T00:00:02Z','vcan0',291,0,0,0,1,X'01')`)
	if err!=nil{t.Fatalf("insert active field frames: %v",err)}
	end:=httptest.NewRequest(http.MethodPost,"/api/activity-sessions/end",bytes.NewBufferString(`{"session_id":1}`))
	res=httptest.NewRecorder();app.handleActivitySessionEnd(res,end)
	if res.Code!=http.StatusOK{t.Fatalf("end session: %d %s",res.Code,res.Body.String())}
	return app
}

func postManualFieldDiscovery(t *testing.T,app *App,request saveManualFieldDiscoveryRequest)*httptest.ResponseRecorder{
	t.Helper();body,err:=json.Marshal(request);if err!=nil{t.Fatal(err)}
	req:=httptest.NewRequest(http.MethodPost,"/api/discoveries/manual-fields",bytes.NewReader(body))
	res:=httptest.NewRecorder();app.handleManualFieldDiscoveries(res,req);return res
}

func TestManualFieldDiscoveryRegistersOnlyTheSelectedActiveBit(t *testing.T){
	app:=completedActiveFieldSession(t)
	request:=saveManualFieldDiscoveryRequest{SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:1,ByteOrder:"little_endian",Name:"Test bit",Category:"Body"}
	res:=postManualFieldDiscovery(t,app,request)
	if res.Code!=http.StatusOK{t.Fatalf("save active bit: %d %s",res.Code,res.Body.String())}
	var count int
	if err:=app.db.QueryRow(`SELECT COUNT(*) FROM manual_field_discoveries`).Scan(&count);err!=nil{t.Fatal(err)}
	if count!=1{t.Fatalf("registered %d fields, want exactly one",count)}
	request.StartBit=1
	request.Name="Inactive bit"
	res=postManualFieldDiscovery(t,app,request)
	if res.Code!=http.StatusConflict{t.Fatalf("inactive bit status=%d, want conflict: %s",res.Code,res.Body.String())}
	if err:=app.db.QueryRow(`SELECT COUNT(*) FROM manual_field_discoveries`).Scan(&count);err!=nil{t.Fatal(err)}
	if count!=1{t.Fatalf("inactive bit created another discovery; count=%d",count)}
}

func TestManualFieldDiscoveryRegistersAnActiveByteAsOneField(t *testing.T){
	app:=completedActiveFieldSession(t)
	res:=postManualFieldDiscovery(t,app,saveManualFieldDiscoveryRequest{
		SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:8,ByteOrder:"little_endian",Name:"Byte 0",Category:"Body",
	})
	if res.Code!=http.StatusOK{t.Fatalf("save active byte: %d %s",res.Code,res.Body.String())}
	var count int
	if err:=app.db.QueryRow(`SELECT COUNT(*) FROM manual_field_discoveries WHERE bit_length=8`).Scan(&count);err!=nil{t.Fatal(err)}
	if count!=1{t.Fatalf("registered %d byte discoveries, want one",count)}
}

func TestManualFieldDiscoveryRejectsInvalidFieldBoundaries(t *testing.T){
	app:=completedActiveFieldSession(t)
	for _,request:=range []saveManualFieldDiscoveryRequest{
		{SessionID:1,NetworkID:1,CANID:291,StartBit:64,BitLength:1,ByteOrder:"little_endian",Name:"Invalid",Category:"Other"},
		{SessionID:1,NetworkID:1,CANID:291,StartBit:1,BitLength:8,ByteOrder:"little_endian",Name:"Unaligned",Category:"Other"},
		{SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:8,ByteOrder:"big_endian",Name:"Unsupported order",Category:"Other"},
	}{
		res:=postManualFieldDiscovery(t,app,request)
		if res.Code!=http.StatusBadRequest{t.Fatalf("invalid field status=%d, want bad request: %s",res.Code,res.Body.String())}
	}
}
