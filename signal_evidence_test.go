package main

import "testing"

func TestAssessBinaryPhaseEvidenceFindsRepeatableSwitchState(t *testing.T) {
	baseline := map[uint64]struct{}{0: {}}
	observations := []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "hazards_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		{SessionID: 11, PhaseKey: "hazards_observed_repeat_1", SampleCount: 600, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 600}},
	}
	got := assessBinaryPhaseEvidence(1, baseline, observations)
	if got.Classification != "repeatable_binary_behaviour" {
		t.Fatalf("classification = %q; want repeatable_binary_behaviour (%s)", got.Classification, got.Reason)
	}
	if got.SupportingSessions != 2 || got.ChangedSessions != 2 || got.EvidenceScore < 80 {
		t.Fatalf("unexpected evidence assessment: %+v", got)
	}
}

func TestAssessBinaryPhaseEvidenceRejectsUnstableBaseline(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}, 1: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
	})
	if got.Classification != "binary_baseline_unstable" {
		t.Fatalf("classification = %q; want binary_baseline_unstable", got.Classification)
	}
}

func TestAssessBinaryPhaseEvidenceDoesNotOverstateSingleSession(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
	})
	if got.Classification != "binary_state_change_candidate" {
		t.Fatalf("classification = %q; want binary_state_change_candidate", got.Classification)
	}
	if got.SupportingSessions != 1 || got.ChangedSessions != 1 {
		t.Fatalf("unexpected session counts: %+v", got)
	}
}

func TestAssessBinaryPhaseEvidenceRequiresSufficientSamples(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: minimumSignalSamples-1, Counts: map[uint64]int{1: 500}},
	})
	if got.Classification != "unclassified_bit" || got.SupportingSessions != 0 {
		t.Fatalf("insufficient samples were accepted: %+v", got)
	}
}

func TestAssessBinaryPhaseEvidenceDoesNotClassifyMultibitFieldAsSwitch(t *testing.T) {
	got := assessBinaryPhaseEvidence(8, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
	})
	if got.Classification != "variable_field" {
		t.Fatalf("classification = %q; want variable_field", got.Classification)
	}
}

func TestAssessBinaryPhaseEvidenceRequiresChangedStateInEveryRepeatedSession(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		{SessionID: 11, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 0, LastValue: 0, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{0: 500}},
	})
	if got.Classification != "binary_state_change_candidate" {
		t.Fatalf("classification = %q; want binary_state_change_candidate", got.Classification)
	}
	if got.ChangedSessions != 1 {
		t.Fatalf("changed sessions = %d; want 1", got.ChangedSessions)
	}
}

func TestAssessBinaryPhaseEvidenceIgnoresUntouchedProtocolBaseline(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_baseline", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
	})
	if got.Classification != "unclassified_bit" || got.SupportingSessions != 0 {
		t.Fatalf("protocol baseline must not count as an action: %+v", got)
	}
}

func TestAssessBinaryPhaseEvidenceRequiresStableChangedEnding(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_action_repeat_1", SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
		{SessionID: 11, PhaseKey: "brake_action_repeat_1", SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.5, TrailingRunFraction: 0.5, Counts: map[uint64]int{0: 250, 1: 250}},
	})
	if got.Classification != "binary_state_change_candidate" {
		t.Fatalf("unstable ending was overstated: %+v", got)
	}
}

func TestAssessBinaryPhaseEvidenceRejectsDifferentTemporalSignatures(t *testing.T) {
	got := assessBinaryPhaseEvidence(1, map[uint64]struct{}{0: {}}, []binaryPhaseEvidence{
		{SessionID: 10, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 1, LastValue: 1, LeadingRunFraction: 1, TrailingRunFraction: 1, Counts: map[uint64]int{1: 500}},
		{SessionID: 11, PhaseKey: "brake_observed_repeat_1", SampleCount: 500, FirstValue: 0, LastValue: 1, TransitionCount: 1, LeadingRunFraction: 0.2, TrailingRunFraction: 0.8, Counts: map[uint64]int{0: 100, 1: 400}},
	})
	if got.Classification != "binary_state_change_candidate" {
		t.Fatalf("different temporal signatures were overstated: %+v", got)
	}
	if got.ConsistentSessions != 1 {
		t.Fatalf("consistent sessions = %d; want 1", got.ConsistentSessions)
	}
}
