package main

import (
	"encoding/json"
	"testing"
)

func pulseTestObservation(candidate, session int64, phase string, counts map[string]int, first, last uint64, transitions int64, intervalCount int, duration float64, timingValid bool) signalContextObservation {
	encoded, _ := json.Marshal(counts)
	return signalContextObservation{
		CandidateID:candidate, ContextType:"training", Protocol:"lock_button",
		TrainingSessionID:session, PhaseKey:phase, BitLength:1,
		SampleCount:500, FirstValue:first, LastValue:last,
		TransitionCount:transitions, ValueCounts:encoded,
		TransitionIntervalCount:intervalCount,
		MeanTransitionIntervalSeconds:duration, TimingValid:timingValid,
		LeadingRunFraction:0.9, TrailingRunFraction:0.9,
	}
}

func completePulseTestSession(candidate, session int64, duration1, duration2 float64) []signalContextObservation {
	return []signalContextObservation{
		pulseTestObservation(candidate, session, "lock_button_baseline", map[string]int{"0":500}, 0, 0, 0, 0, 0, false),
		pulseTestObservation(candidate, session, "lock_button_press_1", map[string]int{"0":498,"1":2}, 0, 0, 2, 1, duration1, true),
		pulseTestObservation(candidate, session, "lock_button_observed_1", map[string]int{"0":500}, 0, 0, 0, 0, 0, false),
		pulseTestObservation(candidate, session, "lock_button_press_2", map[string]int{"0":498,"1":2}, 0, 0, 2, 1, duration2, true),
		pulseTestObservation(candidate, session, "lock_button_observed_2", map[string]int{"0":500}, 0, 0, 0, 0, 0, false),
	}
}

func TestAssessMomentaryPulsePatternsFindsRepeatablePulse(t *testing.T) {
	items := append(completePulseTestSession(5, 20, 0.15, 0.16), completePulseTestSession(5, 21, 0.16, 0.15)...)
	got := assessMomentaryPulsePatterns(items)[momentaryPulseKey{CandidateID:5, Protocol:"lock_button"}]
	if got.Classification != "repeatable_momentary_pulse" || got.SupportingSessions != 2 || got.ConfirmedSessions != 2 {
		t.Fatalf("unexpected momentary pulse assessment: %+v", got)
	}
	if got.PulseDurationSeconds < 0.15 || got.PulseDurationSeconds > 0.16 {
		t.Fatalf("unexpected pulse duration: %v", got.PulseDurationSeconds)
	}
}

func TestAssessMomentaryPulsePatternsKeepsSingleSessionAsCandidate(t *testing.T) {
	items := completePulseTestSession(5, 20, 0.15, 0.16)
	got := assessMomentaryPulsePatterns(items)[momentaryPulseKey{CandidateID:5, Protocol:"lock_button"}]
	if got.Classification != "momentary_pulse_candidate" || got.SupportingSessions != 1 || got.ConfirmedSessions != 0 {
		t.Fatalf("single session was overstated: %+v", got)
	}
}

func TestAssessMomentaryPulsePatternsRejectsUnstableOrUnreturnedSignal(t *testing.T) {
	items := completePulseTestSession(5, 20, 0.15, 0.16)
	items[0].ValueCounts = json.RawMessage(`{"0":250,"1":250}`)
	got := assessMomentaryPulsePatterns(items)
	if _, exists := got[momentaryPulseKey{CandidateID:5, Protocol:"lock_button"}]; exists {
		t.Fatal("unstable released baseline was accepted")
	}

	items = completePulseTestSession(5, 20, 0.15, 0.16)
	items[2].ValueCounts = json.RawMessage(`{"0":250,"1":250}`)
	items[2].TransitionCount = 2
	got = assessMomentaryPulsePatterns(items)
	if _, exists := got[momentaryPulseKey{CandidateID:5, Protocol:"lock_button"}]; exists {
		t.Fatal("signal that did not return to baseline was accepted")
	}
}

func TestAssessMomentaryPulsePatternsRejectsInconsistentPulseDurations(t *testing.T) {
	items := append(completePulseTestSession(5, 20, 0.10, 0.12), completePulseTestSession(5, 21, 0.40, 0.45)...)
	got := assessMomentaryPulsePatterns(items)[momentaryPulseKey{CandidateID:5, Protocol:"lock_button"}]
	if got.Classification != "inconsistent_momentary_pulse" {
		t.Fatalf("inconsistent duration was overstated: %+v", got)
	}
}
