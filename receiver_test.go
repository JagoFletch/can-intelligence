package main

import "testing"

func TestCaptureSourcesForMode(t *testing.T) {
	home, err := captureSourcesForMode("HOME")
	if err != nil {
		t.Fatal(err)
	}
	if len(home) != 1 || home[0].interfaceName != "vcan0" {
		t.Fatalf("HOME sources = %+v, want only vcan0", home)
	}

	van, err := captureSourcesForMode("VAN")
	if err != nil {
		t.Fatal(err)
	}
	if len(van) != 2 {
		t.Fatalf("VAN source count = %d, want 2", len(van))
	}
	if van[0].interfaceName != "can0" || van[1].interfaceName != "can1" {
		t.Fatalf("VAN interfaces = %s, %s; want can0 and can1", van[0].interfaceName, van[1].interfaceName)
	}
	if van[0].networkKey == van[1].networkKey {
		t.Fatal("HS-CAN and MS-CAN must use separate network keys")
	}
	if van[0].bitrate != 500000 {
		t.Fatalf("HS-CAN bitrate = %d, want 500000", van[0].bitrate)
	}
	if van[1].bitrate != 0 {
		t.Fatalf("MS-CAN bitrate = %d; it must remain unknown until measured", van[1].bitrate)
	}
	if _, err := captureSourcesForMode("OTHER"); err == nil {
		t.Fatal("invalid mode should be rejected")
	}
}
