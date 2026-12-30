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
	if source.bitrate != 500000 {
		t.Errorf("bitrate = %d, want 500000", source.bitrate)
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

func TestPhysicalCaptureSourcesKeepNetworksDistinct(t *testing.T) {
	sources := physicalCaptureSources()
	if len(sources) != 2 {
		t.Fatalf("physical source count = %d, want 2", len(sources))
	}

	hs, ms := sources[0], sources[1]
	if hs.interfaceName != "can0" || hs.networkKey != "physical:hs-can:can0" ||
		hs.adapterSerial != hsCANAdapterSerial || hs.usbDevicePath != "1-1.3" {
		t.Fatalf("unexpected HS-CAN source mapping: %+v", hs)
	}
	if hs.bitrate != 500000 {
		t.Fatalf("HS-CAN bitrate = %d, want 500000", hs.bitrate)
	}
	if ms.interfaceName != "can1" || ms.networkKey != "physical:ms-can:can1" ||
		ms.adapterSerial != msCANAdapterSerial || ms.usbDevicePath != "1-1.5" {
		t.Fatalf("unexpected MS-CAN source mapping: %+v", ms)
	}
	if ms.bitrate != 0 {
		t.Fatalf("MS-CAN bitrate = %d, want unset until measured", ms.bitrate)
	}
	if hs.networkKey == ms.networkKey || hs.networkName == ms.networkName {
		t.Fatal("HS-CAN and MS-CAN must have distinct network identities")
	}
}

func TestParseIndependentCANMode(t *testing.T) {
 for _, tc := range []struct{ input, want string }{
  {"PHYSICAL\n", "VAN"}, {" VIRTUAL ", "HOME"},
  {"HOME", ""}, {"VAN", ""}, {"AUTO", ""}, {"", ""},
 } {
  got, err := parseCANMode([]byte(tc.input))
  if got != tc.want || (err != nil) != (tc.want == "") {
   t.Errorf("parseCANMode(%q) = %q, %v; want %q", tc.input, got, err, tc.want)
  }
 }
}
