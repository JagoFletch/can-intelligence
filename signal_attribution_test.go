package main

import "testing"

func attributionObservation(candidate int64, contextType, protocol, phase, state string, session int64, transitions int64) signalContextObservation {
	return signalContextObservation{
		CandidateID: candidate, CANID: "0x123", Format: "Standard",
		StartBit: 3, BitLength: 1, ContextType: contextType, Protocol: protocol,
		PhaseKey: phase, ReferenceState: state, TrainingSessionID: session,
		SampleCount: 100, TransitionCount: transitions,
		ChangeRate: float64(transitions) / 99,
	}
}

func TestEventAttributionRequiresRepeatedPositiveAndNegativeEvidence(t *testing.T) {
	observations := []signalContextObservation{
		attributionObservation(1, "baseline", "", "baseline_position_0_initial", "position_0", 1, 0),
		attributionObservation(1, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(1, "baseline", "", "baseline_position_2_settled", "position_2", 1, 0),
		attributionObservation(1, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(1, "training", "hazards", "hazards_observed_repeat_1", "position_2", 10, 2),
		attributionObservation(1, "training", "hazards", "hazards_observed_repeat_1", "position_2", 11, 2),
		attributionObservation(1, "training", "brake", "brake_observed", "position_2", 20, 0),
		attributionObservation(1, "training", "brake", "brake_observed", "position_2", 21, 0),
		attributionObservation(1, "training", "clutch", "clutch_observed", "position_2", 30, 0),
		attributionObservation(1, "training", "clutch", "clutch_observed", "position_2", 31, 0),
	}
	result := assessSignalEventAttribution(observations, nil, nil)
	if len(result) != 1 { t.Fatalf("expected one attribution, got %d", len(result)) }
	got := result[0]
	if got.Classification != "event_specific_repeatable" {
		t.Fatalf("expected event-specific repeatable, got %q (%s)", got.Classification, got.Reason)
	}
	if got.RepeatableProtocols != 1 || got.NegativeControlProtocols != 2 {
		t.Fatalf("unexpected evidence counts: %+v", got)
	}
}

func TestEventAttributionBaselineActivityConfoundsSpecificity(t *testing.T) {
	observations := []signalContextObservation{
		attributionObservation(2, "baseline", "", "baseline_position_0_initial", "position_0", 1, 3),
		attributionObservation(2, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(2, "baseline", "", "baseline_position_2_settled", "position_2", 1, 0),
		attributionObservation(2, "training", "hazards", "hazards_observed_repeat_1", "position_2", 10, 2),
		attributionObservation(2, "training", "hazards", "hazards_observed_repeat_1", "position_2", 11, 2),
		attributionObservation(2, "training", "brake", "brake_observed", "position_2", 20, 0),
		attributionObservation(2, "training", "brake", "brake_observed", "position_2", 21, 0),
		attributionObservation(2, "training", "clutch", "clutch_observed", "position_2", 30, 0),
		attributionObservation(2, "training", "clutch", "clutch_observed", "position_2", 31, 0),
	}
	got := assessSignalEventAttribution(observations, nil, nil)[0]
	if got.Classification != "background_confounded" || !got.BaselineActive {
		t.Fatalf("baseline activity should prevent event-specific attribution: %+v", got)
	}
	if len(got.BaselineActiveStates) != 1 || got.BaselineActiveStates[0] != "position_0" {
		t.Fatalf("unexpected baseline states: %v", got.BaselineActiveStates)
	}
}

func TestEventAttributionDoesNotPromoteSingleSessionOrMissingControls(t *testing.T) {
	observations := []signalContextObservation{
		attributionObservation(3, "baseline", "", "baseline_position_0_initial", "position_0", 1, 0),
		attributionObservation(3, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(3, "baseline", "", "baseline_position_2_settled", "position_2", 1, 0),
		attributionObservation(3, "training", "hazards", "hazards_observed_repeat_1", "position_2", 10, 2),
		attributionObservation(3, "training", "brake", "brake_observed", "position_2", 20, 0),
		attributionObservation(3, "training", "brake", "brake_observed", "position_2", 21, 0),
	}
	got := assessSignalEventAttribution(observations, nil, nil)[0]
	if got.Classification != "candidate_or_inconclusive" {
		t.Fatalf("single-session evidence must remain inconclusive, got %q", got.Classification)
	}
}

func TestEventAttributionIdentifiesMultiProtocolResponseAndGroupContext(t *testing.T) {
	observations := []signalContextObservation{
		attributionObservation(4, "baseline", "", "baseline_position_0_initial", "position_0", 1, 0),
		attributionObservation(4, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(4, "baseline", "", "baseline_position_2_settled", "position_2", 1, 0),
		attributionObservation(4, "training", "hazards", "hazards_observed_repeat_1", "position_2", 10, 2),
		attributionObservation(4, "training", "hazards", "hazards_observed_repeat_1", "position_2", 11, 2),
		attributionObservation(4, "training", "brake", "brake_observed", "position_2", 20, 2),
		attributionObservation(4, "training", "brake", "brake_observed", "position_2", 21, 2),
	}
	relationships := []signalRelationship{{CandidateAID:4, CandidateBID:5, EvidenceStatus:"repeatable"}}
	groups := []signalGroup{{ID:"hazards:4-5-6", Members:[]signalGroupMember{{CandidateID:4, TemporalRole:"Earlier-changing signal"}}}}
	got := assessSignalEventAttribution(observations, relationships, groups)[0]
	if got.Classification != "multi_event_associated" {
		t.Fatalf("expected shared multi-protocol association, got %q", got.Classification)
	}
	if got.RelationshipCount != 1 || len(got.GroupIDs) != 1 || len(got.TemporalRoles) != 1 {
		t.Fatalf("relationship/group context missing: %+v", got)
	}
}

func TestEventAttributionWithholdsSpecificityWithoutAllBaselineStates(t *testing.T) {
	observations := []signalContextObservation{
		attributionObservation(5, "baseline", "", "baseline_position_0_initial", "position_0", 1, 0),
		attributionObservation(5, "baseline", "", "baseline_position_1_settled", "position_1", 1, 0),
		attributionObservation(5, "training", "hazards", "hazards_observed_repeat_1", "position_2", 10, 2),
		attributionObservation(5, "training", "hazards", "hazards_observed_repeat_1", "position_2", 11, 2),
		attributionObservation(5, "training", "brake", "brake_observed", "position_2", 20, 0),
		attributionObservation(5, "training", "brake", "brake_observed", "position_2", 21, 0),
		attributionObservation(5, "training", "clutch", "clutch_observed", "position_2", 30, 0),
		attributionObservation(5, "training", "clutch", "clutch_observed", "position_2", 31, 0),
	}
	got := assessSignalEventAttribution(observations, nil, nil)[0]
	if got.Classification != "insufficient_baseline_coverage" || got.BaselineComplete {
		t.Fatalf("incomplete baseline must prevent event-specific attribution: %+v", got)
	}
}
