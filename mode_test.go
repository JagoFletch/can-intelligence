package main

import "testing"

func TestResolveCaptureSourceHome(t *testing.T) {
	source, err := resolveCaptureSource("HOME")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if source.interfaceName != "vcan0" {
		t.Errorf("interface = %q, want vcan0", source.interfaceName)
	}
	if source.networkType != "virtual" {
		t.Errorf("network type = %q, want virtual", source.networkType)
	}
	if source.networkKey != "virtual:vcan0" {
		t.Errorf("network key = %q, want virtual:vcan0", source.networkKey)
	}
	if source.mode != "virtual" {
		t.Errorf("capture mode = %q, want virtual", source.mode)
	}
}

func TestResolveCaptureSourceVan(t *testing.T) {
	source, err := resolveCaptureSource("VAN")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if source.interfaceName != "can0" {
		t.Errorf("interface = %q, want can0", source.interfaceName)
	}
	if source.networkType != "physical" {
		t.Errorf("network type = %q, want physical", source.networkType)
	}
	if source.networkKey != "physical:hs-can:can0" {
		t.Errorf("network key = %q, want physical:hs-can:can0", source.networkKey)
	}
	if source.bitrate != 125000 {
		t.Errorf("bitrate = %d, want 125000", source.bitrate)
	}
	if source.mode != "listen-only" {
		t.Errorf("capture mode = %q, want listen-only", source.mode)
	}
}

func TestResolveCaptureSourceRejectsInvalidModes(t *testing.T) {
	tests := []string{"", "home", "van", "UNKNOWN", "VAN\nHOME"}

	for _, mode := range tests {
		if _, err := resolveCaptureSource(mode); err == nil {
			t.Errorf("mode %q should have been rejected", mode)
		}
	}
}

func TestResolveCaptureSourceTrimsWhitespace(t *testing.T) {
	source, err := resolveCaptureSource(" HOME\n")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if source.interfaceName != "vcan0" {
		t.Errorf("interface = %q, want vcan0", source.interfaceName)
	}
}
