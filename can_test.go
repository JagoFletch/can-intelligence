package main

import "testing"

func TestCanDetailsAreSafe(t *testing.T) {
	tests := []struct {
		name    string
		details string
		want    bool
	}{
		{
			name:    "500k listen-only",
			details: "can0: <NOARP,UP> mtu 16 qdisc pfifo_fast state UP mode DEFAULT group default qlen 10 link/can promiscuity 0 bitrate 500000 sample-point 0.875 tq 125 prop-seg 6 phase-seg1 7 phase-seg2 2 sjw 1 brp 5 listen-only",
			want:    true,
		},
		{
			name:    "incorrect 125k HS-CAN bitrate",
			details: "can0: bitrate 125000 listen-only",
			want:    false,
		},
		{
			name:    "wrong bitrate",
			details: "can0: bitrate 250000 listen-only",
			want:    false,
		},
		{
			name:    "missing bitrate",
			details: "can0: listen-only",
			want:    false,
		},
		{
			name:    "missing listen-only",
			details: "can0: bitrate 500000",
			want:    false,
		},
		{
			name:    "empty output",
			details: "",
			want:    false,
		},
		{
			name:    "case insensitive",
			details: "can0: BITRATE 500000 LISTEN-ONLY",
			want:    true,
		},
		{
			name:    "Linux kernel angle-bracket listen-only",
			details: "can <LISTEN-ONLY> state STOPPED bitrate 500000",
			want:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := canDetailsAreSafe(tt.details); got != tt.want {
				t.Errorf("canDetailsAreSafe() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestConfiguredCANBitrate(t *testing.T) {
	tests := []struct {
		name    string
		details string
		want    int
		ok      bool
	}{
		{"125 kbit/s", "can0: bitrate 125000 listen-only", 125000, true},
		{"500 kbit/s", "can0: bitrate 500000 listen-only", 500000, true},
		{"unsupported bitrate", "can0: bitrate 250000 listen-only", 0, false},
		{"missing bitrate", "can0: listen-only", 0, false},
		{"invalid bitrate", "can0: bitrate invalid listen-only", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := configuredCANBitrate(tt.details)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("configuredCANBitrate() = (%d, %v), want (%d, %v)", got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestCanDetailsAreSafeAtBitrate(t *testing.T) {
	tests := []struct {
		name    string
		details string
		bitrate int
		want    bool
	}{
		{"50k listen-only", "can0: bitrate 50000 listen-only", 50000, true},
		{"83333 listen-only", "can0: bitrate 83333 listen-only", 83333, true},
		{"100k listen-only", "can0: bitrate 100000 listen-only", 100000, true},
		{"125k listen-only", "can0: bitrate 125000 listen-only", 125000, true},
		{"250k listen-only", "can0: bitrate 250000 listen-only", 250000, true},
		{"500k listen-only", "can0: bitrate 500000 listen-only", 500000, true},
		{"1M listen-only", "can0: bitrate 1000000 listen-only", 1000000, true},
		{"wrong bitrate", "can0: bitrate 500000 listen-only", 250000, false},
		{"missing listen-only", "can0: bitrate 250000", 250000, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := canDetailsAreSafeAtBitrate(tt.details, tt.bitrate); got != tt.want {
				t.Errorf("canDetailsAreSafeAtBitrate() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseCANInterfaceState(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		wantUp  bool
		wantErr bool
	}{
		{
			name:   "interface up",
			output: "5: can0: <NOARP,UP,LOWER_UP> mtu 16",
			wantUp: true,
		},
		{
			name:   "interface down",
			output: "5: can0: <NOARP,DOWN> mtu 16",
			wantUp: false,
		},
		{
			name:    "missing flags",
			output:  "5: can0: mtu 16",
			wantErr: true,
		},
		{
			name:    "empty output",
			output:  "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCANInterfaceState(tt.output)

			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}

			if err == nil && got != tt.wantUp {
				t.Errorf("state = %v, want %v", got, tt.wantUp)
			}
		})
	}
}
