package main

import (
	"testing"
	"time"
)

func TestPassiveTransitOdometer(t *testing.T) {
	f := parsedCANFrame{iface:"can0", canID:0x342, dlc:8, data:[]byte{0,6,6,0x7C,0x0E,3,0x7F,0x79}}
	if km, ok := decodePassiveTransitOdometer(f); !ok || km != 229241 {
		t.Fatalf("expected captured 229241 km, got %d %t", km, ok)
	}
	f.data[7]++
	if km, ok := decodePassiveTransitOdometer(f); !ok || km != 229242 {
		t.Fatalf("expected incremented mileage, got %d %t", km, ok)
	}
	for _, change := range []func(*parsedCANFrame){
		func(p *parsedCANFrame){p.iface="can1"},
		func(p *parsedCANFrame){p.iface="vcan0"},
		func(p *parsedCANFrame){p.canID=0x343},
		func(p *parsedCANFrame){p.extended=true},
		func(p *parsedCANFrame){p.remote=true},
		func(p *parsedCANFrame){p.error=true},
		func(p *parsedCANFrame){p.dlc=7},
		func(p *parsedCANFrame){p.data=p.data[:7]},
		func(p *parsedCANFrame){p.data=[]byte{0,0,0,0,0,0,0,0}},
		func(p *parsedCANFrame){p.data=[]byte{0,0,0,0,0,255,255,255}},
	} {
		invalid := f
		change(&invalid)
		if _, ok := decodePassiveTransitOdometer(invalid); ok {t.Fatal("accepted invalid frame")}
	}
}

func TestPassiveOdometerFreshness(t *testing.T) {
	m := NewCaptureManager(nil)
	m.statuses["can0"] = CaptureStatus{Running:true,CaptureID:12}
	m.passiveOdometerCaptureID = 12
	m.passiveOdometerKM = 229241
	m.passiveOdometerAt = time.Now()
	if km, ok := m.passiveOdometer(); !ok || km != 229241 {t.Fatal("fresh reading not returned")}
	m.passiveOdometerAt = time.Now().Add(-6*time.Second)
	if _, ok := m.passiveOdometer(); ok {t.Fatal("stale reading returned")}
	m.passiveOdometerAt = time.Now()
	m.statuses["can0"] = CaptureStatus{Running:true,CaptureID:13}
	if _, ok := m.passiveOdometer(); ok {t.Fatal("old capture reading returned")}
}
