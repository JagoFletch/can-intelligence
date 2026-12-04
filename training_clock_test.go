package main

import (
	"testing"
	"time"
)

func TestMonotonicTrainingPhaseClockRejectsEarlyAdvanceAndAllowsElapsedPhase(t *testing.T) {
	manager := NewTrainingManager(nil, nil)
	manager.setPhaseClock(42, 3, time.Now())

	if err := manager.requirePhaseElapsed(42, 3, "", 1); err == nil {
		t.Fatal("phase was accepted before its monotonic duration elapsed")
	}

	started, ok := manager.phaseClock(42, 3)
	if !ok {
		t.Fatal("phase clock was not retained")
	}
	manager.setPhaseClock(42, 3, started.Add(-2*time.Second))
	if err := manager.requirePhaseElapsed(42, 3, "", 1); err != nil {
		t.Fatalf("elapsed monotonic phase was rejected: %v", err)
	}
}

func TestMonotonicTrainingPhaseClockDoesNotFallBackWhenMissing(t *testing.T) {
	manager := NewTrainingManager(nil, nil)
	if err := manager.requirePhaseElapsed(99, 1, time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano), 1); err == nil {
		t.Fatal("missing monotonic clock fell back to wall-clock timestamp")
	}
}
