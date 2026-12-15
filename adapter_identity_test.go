package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestApprovedCANAdapterMapping(t *testing.T) {
	tests := []struct {
		iface string
		serial string
		path string
	}{
		{"can0", "207C338C363050112", "1-1.3"},
		{"can1", "206C37A8484550102", "1-1.5"},
	}
	for _, tt := range tests {
		got, ok := approvedCANAdapters[tt.iface]
		if !ok {
			t.Fatalf("no approved mapping for %s", tt.iface)
		}
		if got.serial != tt.serial || got.usbDevicePath != tt.path {
			t.Errorf("%s mapping = (%q, %q), want (%q, %q)", tt.iface, got.serial, got.usbDevicePath, tt.serial, tt.path)
		}
	}
}

func TestReadTrimmed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value")
	if err := os.WriteFile(path, []byte("  sample-value\n"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readTrimmed(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != "sample-value" {
		t.Fatalf("readTrimmed() = %q, want sample-value", got)
	}
}

func TestVerifyCANAdapterIdentityRejectsUnknownInterface(t *testing.T) {
	if err := verifyCANAdapterIdentity("can2"); err == nil {
		t.Fatal("unapproved interface should be rejected")
	}
}
