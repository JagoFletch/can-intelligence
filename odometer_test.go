package main

import (
	"math"
	"testing"
)

func TestParseFordIPCODOResponse(t *testing.T) {
	// 0x0015E2A0 is 1,434,272 tenths of a kilometre.
	payload := []byte{0x62, 0x61, 0x80, 0x00, 0x15, 0xE2}
	km, miles, err := parseFordIPCODOResponse(payload)
	if err != nil {
		t.Fatalf("parseFordIPCODOResponse returned error: %v", err)
	}
	if km != 560.2 {
		t.Fatalf("kilometres = %.1f, want 560.2", km)
	}
	if math.Abs(miles-348.1) > 0.1 {
		t.Fatalf("miles = %.2f, want approximately 348.1", miles)
	}
}

func TestParseFordIPCODOResponseRejectsInvalidPayloads(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "short", payload: []byte{0x62, 0x61, 0x80}},
		{name: "wrong DID", payload: []byte{0x62, 0x61, 0x81, 0x00, 0x00, 0x01}},
		{name: "negative response", payload: []byte{0x7F, 0x22, 0x31}},
		{name: "zero reading", payload: []byte{0x62, 0x61, 0x80, 0x00, 0x00, 0x00}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := parseFordIPCODOResponse(test.payload); err == nil {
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
