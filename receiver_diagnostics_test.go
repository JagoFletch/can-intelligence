package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReceiverDiagnosticState(t *testing.T) {
	tests := []struct {
		name string
		diagnostic receiverDiagnostic
		want string
	}{
		{
			name: "physical buses are not applicable in HOME",
			diagnostic: receiverDiagnostic{Applicable: false},
			want: "not_applicable",
		},
		{
			name: "missing adapter is a fault",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "missing", Bitrate: 125000},
			want: "fault",
		},
		{
			name: "unconfirmed bitrate waits safely",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, Bitrate: 0},
			want: "waiting",
		},
		{
			name: "interface down is a fault",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, Bitrate: 500000},
			want: "fault",
		},
		{
			name: "listen only must be verified",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, InterfaceUp: true, Bitrate: 500000},
			want: "fault",
		},
		{
			name: "stopped receiver waits",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, InterfaceUp: true, ListenOnly: true, Bitrate: 500000},
			want: "waiting",
		},
		{
			name: "running receiver without frames is no traffic",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, InterfaceUp: true, ListenOnly: true, ReceiverRunning: true, Bitrate: 500000},
			want: "no_traffic",
		},
		{
			name: "frames received means receiving",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, InterfaceUp: true, ListenOnly: true, ReceiverRunning: true, FramesReceived: 1, Bitrate: 500000},
			want: "receiving",
		},
		{
			name: "virtual receiver can receive frames without adapter checks",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "virtual", InterfaceExists: true, InterfaceUp: true, ReceiverRunning: true, FramesReceived: 2},
			want: "receiving",
		},
		{
			name: "capture error overrides running status",
			diagnostic: receiverDiagnostic{Applicable: true, NetworkType: "physical", AdapterStatus: "verified", InterfaceExists: true, InterfaceUp: true, ListenOnly: true, ReceiverRunning: true, FramesReceived: 5, CaptureError: "disk error", Bitrate: 500000},
			want: "fault",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := receiverDiagnosticState(tt.diagnostic); got != tt.want {
				t.Fatalf("state = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestReceiverDiagnosticsRequiresGET(t *testing.T) {
	app := &App{}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/api/diagnostics/receivers", nil)
	app.handleReceiverDiagnostics(recorder, request)
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusMethodNotAllowed)
	}
}
