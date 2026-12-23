package main

import (
	"context"
	"math"
	"testing"
)

func TestParseFordPCMODOResponse(t *testing.T) {
	// Captured FORScan PCM response, whole kilometres.
	payload := []byte{0x62, 0xDD, 0x01, 0x03, 0x7F, 0x79}
	km, miles, err := parseFordPCMODOResponse(payload)
	if err != nil {
		t.Fatalf("parseFordPCMODOResponse returned error: %v", err)
	}
	if km != 229241 {
		t.Fatalf("kilometres = %.1f, want 229241", km)
	}
	if math.Abs(miles-142443.75) > 0.1 {
		t.Fatalf("miles = %.2f, want approximately 142443.75", miles)
	}
}

func TestParseFordPCMODOResponseRejectsInvalidPayloads(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "short", payload: []byte{0x62, 0xDD, 0x01}},
		{name: "wrong DID", payload: []byte{0x62, 0xDD, 0x02, 0x00, 0x00, 0x01}},
		{name: "negative response", payload: []byte{0x7F, 0x22, 0x31}},
		{name: "zero reading", payload: []byte{0x62, 0xDD, 0x01, 0x00, 0x00, 0x00}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := parseFordPCMODOResponse(test.payload); err == nil {
				t.Fatal("expected invalid payload to be rejected")
			}
		})
	}
}

func TestCANDetailsListenOnly(t *testing.T) {
	if !canDetailsListenOnly("can0: <NOARP,UP,LOWER_UP> mtu 16 qdisc fq_codel state UP mode DEFAULT group default qlen 10\n link/can promiscuity 0\n can state ERROR-ACTIVE (berr-counter tx 0 rx 0) bitrate 125000 sample-point 0.875\n listen-only on") {
		t.Fatal("expected listen-only configuration to be detected")
	}
	if canDetailsListenOnly("can0: <NOARP,UP,LOWER_UP> mtu 16 qdisc fq_codel state UP\n can state ERROR-ACTIVE bitrate 125000") {
		t.Fatal("unexpected listen-only configuration")
	}
}

func TestOdometerStateCanStartStopAndFinish(t *testing.T) {
	state:=NewOdometerState();ctx,ok:=state.begin()
	if !ok||ctx==nil{t.Fatal("first start should succeed")}
	if _,ok:=state.begin();ok{t.Fatal("duplicate start should be rejected")}
	if !state.stop(){t.Fatal("stop should cancel active read")}
	if ctx.Err()!=context.Canceled{t.Fatalf("context error=%v",ctx.Err())}
	state.finish(ctx.Err());ready,running,_,status:=state.snapshot()
	if ready||running||status!="Stopped"{t.Fatalf("unexpected stopped state: ready=%v running=%v status=%q",ready,running,status)}
}
func TestOdometerStateRetainsSuccessfulReading(t *testing.T) {
	state:=NewOdometerState();if _,ok:=state.begin();!ok{t.Fatal("start should succeed")}
	state.setReading(123.4);state.finish(nil);ready,running,miles,status:=state.snapshot()
	if !ready||running||miles!=123.4||status!="Reading acquired"{t.Fatalf("unexpected acquired state: ready=%v running=%v miles=%v status=%q",ready,running,miles,status)}
	if _,ok:=state.begin();ok{t.Fatal("second acquisition should not start after reading")}
}

func TestDecodeTransitIPC6180Odometer(t *testing.T) {
	query := odometerQuery{key: "ipc_6180", did: 0x6180, scale: 0.1}
	result, stopECU := decodeTransitOdometerResponse(query, []byte{0x62, 0x61, 0x80, 0x00, 0x15, 0xE2})
	if stopECU {
		t.Fatal("positive odometer response must not block the ECU")
	}
	if result.Status != "reading" || result.KM == nil || result.Miles == nil {
		t.Fatalf("unexpected decoded result: %+v", result)
	}
	if math.Abs(*result.KM-560.2) > 0.001 {
		t.Fatalf("kilometres = %.3f, want 560.2", *result.KM)
	}
	if math.Abs(*result.Miles-348.1) > 0.1 {
		t.Fatalf("miles = %.2f, want approximately 348.1", *result.Miles)
	}
}
