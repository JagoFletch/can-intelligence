package main

import (
	"testing"
)

func TestParseCandumpTimestamp(t *testing.T) {
	tests := []struct {
		input   string
		want    int64
		wantErr bool
	}{
		{"1730000000", 1730000000000000000, false},
		{"1730000000.1", 1730000000100000000, false},
		{"1730000000.123456", 1730000000123456000, false},
		{"1730000000.123456789", 1730000000123456789, false},
		{"1730000000.000000", 1730000000000000000, false},
		{"", 0, true},
		{"-1", 0, true},
		{"1730000000.", 0, true},
		{"1730000000.12x", 0, true},
		{"1730000000.1234567890", 0, true},
		{"1730000000.1.2", 0, true},
		{"9223372037", 0, true},
	}

	for _, tt := range tests {
		got, err := parseCandumpTimestamp(tt.input)
		if tt.wantErr {
			if err == nil {
				t.Errorf("%q: expected error", tt.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: unexpected error: %v", tt.input, err)
			continue
		}
		if got != tt.want {
			t.Errorf("%q: got %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestParseCandumpLineTimestampPrecision(t *testing.T) {
	tests := []struct {
		line string
		want int64
	}{
		{"(1730000000.123456) vcan0 123#11223344", 1730000000123456000},
		{"(1730000000.123456789) vcan0 18FF50E5#A1B2C3D4", 1730000000123456789},
		{"(1730000000.123456) vcan0 123#R8", 1730000000123456000},
	}

	for _, tt := range tests {
		frame, err := parseCandumpLine(tt.line)
		if err != nil {
			t.Fatalf("%s: %v", tt.line, err)
		}
		if frame.timestampNS != tt.want {
			t.Errorf("%s: got %d, want %d", tt.line, frame.timestampNS, tt.want)
		}
	}
}

func TestParseCandumpLineRejectsInvalidTimestamp(t *testing.T) {
	line := "(1730000000.1234567890) vcan0 123#11223344"
	if _, err := parseCandumpLine(line); err == nil {
		t.Fatal("expected invalid timestamp to be rejected")
	}
}
