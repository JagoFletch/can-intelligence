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
		{SessionID:1,NetworkID:1,CANID:291,StartBit:63,BitLength:2,ByteOrder:"little_endian",Name:"Out of bounds",Category:"Other"},
		{SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:8,ByteOrder:"big_endian",Name:"Unsupported order",Category:"Other"},
	}{
		res:=postManualFieldDiscovery(t,app,request)
		if res.Code!=http.StatusBadRequest{t.Fatalf("invalid field status=%d, want bad request: %s",res.Code,res.Body.String())}
	}
}

func TestManualFieldDiscoveryPersistsSignalMetadata(t *testing.T) {
	app:=completedActiveFieldSession(t)
	scale:=0.5
	minimum:=0.0
	maximum:=100.0
	request:=saveManualFieldDiscoveryRequest{
		SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:2,ByteOrder:"little_endian",
		Name:"Pedal position",Category:"Powertrain",SignalType:"unsigned",
		ValueMap:map[string]string{"0":"Released","1":"Pressed"},
		Scale:scale,Offset:2,Unit:"%",Minimum:&minimum,Maximum:&maximum,Confidence:0.8,Status:"confirmed",
	}
	res:=postManualFieldDiscovery(t,app,request)
	if res.Code!=http.StatusOK{t.Fatalf("save signal: %d %s",res.Code,res.Body.String())}
	var signalType,valueMap,unit,status string
	var storedScale,offset,confidence float64
	if err:=app.db.QueryRow(`SELECT signal_type,value_map,scale,offset,unit,confidence,status
		FROM manual_field_discoveries WHERE name='Pedal position'`).Scan(&signalType,&valueMap,&storedScale,&offset,&unit,&confidence,&status);err!=nil{t.Fatal(err)}
	if signalType!="unsigned"||valueMap!=`{"0":"Released","1":"Pressed"}`||storedScale!=scale||offset!=2||unit!="%"||confidence!=0.8||status!="confirmed" {
		t.Fatalf("unexpected saved definition: %s %s %v %v %s %v %s",signalType,valueMap,storedScale,offset,unit,confidence,status)
	}
}

func TestManualFieldDiscoverySupportsSignedMultiBitSignals(t *testing.T) {
	app:=completedActiveFieldSession(t)
	request:=saveManualFieldDiscoveryRequest{
		SessionID:1,NetworkID:1,CANID:291,StartBit:0,BitLength:4,ByteOrder:"little_endian",
		Name:"Signed sample",Category:"Test",SignalType:"signed",Signed:true,Scale:1,
	}
	res:=postManualFieldDiscovery(t,app,request)
	if res.Code!=http.StatusOK{t.Fatalf("save signed multi-bit signal: %d %s",res.Code,res.Body.String())}
	var length,signed int
	if err:=app.db.QueryRow(`SELECT bit_length,signed FROM manual_field_discoveries WHERE name='Signed sample'`).Scan(&length,&signed);err!=nil{t.Fatal(err)}
	if length!=4||signed!=1{t.Fatalf("stored length/signed=%d/%d, want 4/1",length,signed)}
}

func TestExtractLittleEndianRaw(t *testing.T) {
	data:=[]byte{0xA5,0x03}
	tests:=[]struct{start,length int;want uint64}{
		{0,1,1},{1,1,0},{0,8,0xA5},{6,4,0x0E},{8,8,0x03},{0,16,0x03A5},
	}
	for _,test:=range tests {
		got,ok:=extractLittleEndianRaw(data,test.start,test.length)
		if !ok||got!=test.want{t.Errorf("extract(%d,%d)=%#x,%v; want %#x",test.start,test.length,got,ok,test.want)}
	}
}
func TestExtractLittleEndianRawRejectsOutOfRange(t *testing.T) {
	if _,ok:=extractLittleEndianRaw([]byte{0xFF},7,2);ok{t.Fatal("expected out-of-range signal to be rejected")}
	if _,ok:=extractLittleEndianRaw([]byte{0xFF},0,0);ok{t.Fatal("expected zero-length signal to be rejected")}
}
func TestSignedSignalValue(t *testing.T) {
	if got:=signedSignalValue(0xF,4);got!=-1{t.Fatalf("got %d, want -1",got)}
	if got:=signedSignalValue(0x7,4);got!=7{t.Fatalf("got %d, want 7",got)}
	if got:=signedSignalValue(^uint64(0),64);got!=-1{t.Fatalf("got %d, want -1",got)}
}
