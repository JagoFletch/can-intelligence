package main

import (
	"errors"
	"testing"
)

func TestCaptureManagerKeepsInterfaceStatusesSeparate(t *testing.T) {
	manager := &CaptureManager{
		sessions: make(map[string]*captureSession),
		statuses: map[string]CaptureStatus{
			"can0": {Running: true, CaptureID: 10, Interface: "can0", FramesReceived: 100, FramesSaved: 98},
			"can1": {Running: true, CaptureID: 11, Interface: "can1", FramesReceived: 40, FramesSaved: 39},
		},
	}

	hs := manager.getStatusForInterface("can0")
	ms := manager.getStatusForInterface("can1")
	if hs.CaptureID != 10 || hs.FramesReceived != 100 || hs.Interface != "can0" {
		t.Fatalf("unexpected HS-CAN status: %+v", hs)
	}
	if ms.CaptureID != 11 || ms.FramesReceived != 40 || ms.Interface != "can1" {
		t.Fatalf("unexpected MS-CAN status: %+v", ms)
	}

	combined := manager.getStatus()
	if !combined.Running || combined.Interface != "can0" {
		t.Fatalf("unexpected aggregate status: %+v", combined)
	}
	if combined.FramesReceived != 140 || combined.FramesSaved != 137 {
		t.Fatalf("aggregate frame counters = received %d saved %d, want 140/137", combined.FramesReceived, combined.FramesSaved)
	}
}

func TestCaptureManagerReportsNoRunningReceiver(t *testing.T) {
	manager := &CaptureManager{
		sessions: make(map[string]*captureSession),
		statuses: map[string]CaptureStatus{
			"can0": {Interface: "can0", FramesReceived: 3, FramesSaved: 3},
		},
	}
	status := manager.getStatus()
	if status.Running || status.Interface != "None" {
		t.Fatalf("unexpected stopped status: %+v", status)
	}
	if status.FramesReceived != 3 || status.FramesSaved != 3 {
		t.Fatalf("historical counters were lost: %+v", status)
	}
}

func TestCaptureErrorsAreScopedToTheirInterface(t *testing.T) {
	manager := &CaptureManager{
		sessions: make(map[string]*captureSession),
		statuses: map[string]CaptureStatus{
			"can0": {Running: true, Interface: "can0"},
			"can1": {Running: true, Interface: "can1"},
		},
	}

	manager.setCaptureError("can0", errors.New("simulated HS-CAN storage failure"))

	hs := manager.getStatusForInterface("can0")
	ms := manager.getStatusForInterface("can1")
	if hs.Error != "simulated HS-CAN storage failure" {
		t.Fatalf("HS-CAN error = %q", hs.Error)
	}
	if ms.Error != "" {
		t.Fatalf("MS-CAN incorrectly inherited HS-CAN error: %q", ms.Error)
	}
}
