package main

import (
	"encoding/json"
	"testing"
)

func TestAssessRepeatedControlCycleFindsTwoStableRepetitions(t *testing.T) {
	phases := map[string]binaryPhaseEvidence{
		"brake_baseline": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
	}
	got := assessRepeatedControlCycle(1, "brake", phases)
	if got.Classification != "control_cycle_candidate" || got.Repetitions != 2 {
		t.Fatalf("unexpected cycle assessment: %+v", got)
	}
}

func TestAssessRepeatedControlCycleRejectsMissingReturn(t *testing.T) {
	phases := map[string]binaryPhaseEvidence{
		"brake_baseline": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
	}
	got := assessRepeatedControlCycle(1, "brake", phases)
	if got.Classification != "insufficient_sequence_evidence" {
		t.Fatalf("missing phases were accepted: %+v", got)
	}
}

func TestAssessRepeatedControlCycleRejectsUnstableBaseline(t *testing.T) {
	got := assessRepeatedControlCycle(1, "brake", map[string]binaryPhaseEvidence{
		"brake_baseline": {SampleCount: 500, FirstValue: 0, LastValue: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
	})
	if got.Classification != "unstable_control_baseline" {
		t.Fatalf("unstable baseline was accepted: %+v", got)
	}
}


func TestAssessSignalControlSequencesRequiresIndependentRepetition(t *testing.T) {
	base := map[string]binaryPhaseEvidence{
		"brake_baseline": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
	}
	var observations []signalContextObservation
	for sessionID := int64(10); sessionID <= 11; sessionID++ {
		for phaseKey, phase := range base {
			counts, err := json.Marshal(phase.Counts)
			if err != nil { t.Fatal(err) }
			observations = append(observations, signalContextObservation{
				CandidateID: 7, ContextType: "training", Protocol: "brake",
				TrainingSessionID: sessionID, PhaseKey: phaseKey, BitLength: 1,
				SampleCount: phase.SampleCount, TransitionCount: phase.TransitionCount,
				FirstValue: phase.FirstValue, LastValue: phase.LastValue,
				LeadingRunFraction: phase.LeadingRunFraction,
				TrailingRunFraction: phase.TrailingRunFraction,
				ValueCounts: counts,
			})
		}
	}
	got := assessSignalControlSequences(observations)[controlSequenceKey{CandidateID: 7, Protocol: "brake"}]
	if got.Classification != "repeatable_control_cycle" || got.SupportingSessions != 2 || got.ConfirmedSessions != 2 {
		t.Fatalf("unexpected aggregate sequence assessment: %+v", got)
	}
}

func TestAssessSignalControlSequencesDoesNotConfirmOneSession(t *testing.T) {
	var observations []signalContextObservation
	phases := map[string]binaryPhaseEvidence{
		"brake_baseline": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_1": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_1": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
		"brake_action_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_observed_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		"brake_return_repeat_2": {SampleCount: 500, FirstValue: 1, LastValue: 0, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		"brake_returned_repeat_2": {SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
	}
	for phaseKey, phase := range phases {
		counts, _ := json.Marshal(phase.Counts)
		observations = append(observations, signalContextObservation{
			CandidateID: 8, ContextType: "training", Protocol: "brake", TrainingSessionID: 20,
			PhaseKey: phaseKey, BitLength: 1, SampleCount: phase.SampleCount,
			TransitionCount: phase.TransitionCount, FirstValue: phase.FirstValue, LastValue: phase.LastValue,
			LeadingRunFraction: phase.LeadingRunFraction, TrailingRunFraction: phase.TrailingRunFraction,
			ValueCounts: counts,
		})
	}
	got := assessSignalControlSequences(observations)[controlSequenceKey{CandidateID: 8, Protocol: "brake"}]
	if got.Classification != "control_cycle_candidate" || got.SupportingSessions != 1 {
		t.Fatalf("single-session sequence was overstated: %+v", got)
	}
}
