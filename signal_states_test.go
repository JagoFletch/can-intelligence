package main

import (
	"encoding/json"
	"fmt"
	"testing"
)

func stateTestObservation(candidate, session int64, protocol, phase string, counts map[string]int, first, last uint64, transitions int64) signalContextObservation {
	encoded, _ := json.Marshal(counts)
	return signalContextObservation{
		CandidateID:candidate, ContextType:"training", Protocol:protocol,
		TrainingSessionID:session, PhaseKey:phase, BitLength:2,
		SampleCount:20, FirstValue:first, LastValue:last,
		TransitionCount:transitions, ValueCounts:encoded,
		LeadingRunFraction:0.9, TrailingRunFraction:0.9,
	}
}

func completeStateTestSession(candidate, session int64, protocol string, target uint64) []signalContextObservation {
	return []signalContextObservation{
		stateTestObservation(candidate, session, protocol, protocol+"_baseline", map[string]int{"0":20}, 0, 0, 0),
		stateTestObservation(candidate, session, protocol, protocol+"_action_repeat_1", map[string]int{"0":10,stringValue(target):10}, 0, target, 1),
		stateTestObservation(candidate, session, protocol, protocol+"_observed_repeat_1", map[string]int{stringValue(target):20}, target, target, 0),
		stateTestObservation(candidate, session, protocol, protocol+"_return_repeat_1", map[string]int{stringValue(target):10,"0":10}, target, 0, 1),
		stateTestObservation(candidate, session, protocol, protocol+"_returned_repeat_1", map[string]int{"0":20}, 0, 0, 0),
		stateTestObservation(candidate, session, protocol, protocol+"_action_repeat_2", map[string]int{"0":10,stringValue(target):10}, 0, target, 1),
		stateTestObservation(candidate, session, protocol, protocol+"_observed_repeat_2", map[string]int{stringValue(target):20}, target, target, 0),
		stateTestObservation(candidate, session, protocol, protocol+"_return_repeat_2", map[string]int{stringValue(target):10,"0":10}, target, 0, 1),
		stateTestObservation(candidate, session, protocol, protocol+"_returned_repeat_2", map[string]int{"0":20}, 0, 0, 0),
	}
}

func stringValue(value uint64) string {
	return fmt.Sprintf("%d", value)
}

func TestAssessMultiStateEncodingsFindsRepeatableGearStates(t *testing.T) {
	var items []signalContextObservation
	for index, state := range []uint64{1,2,3} {
		protocol := fmt.Sprintf("gear_%d", index+1)
		items = append(items, completeStateTestSession(8, 30, protocol, state)...)
		items = append(items, completeStateTestSession(8, 31, protocol, state)...)
	}
	got := assessMultiStateEncodings(items)[8]
	if got.Classification != "repeatable_multistate_encoding" ||
		got.StateCount != 4 || got.SupportingProtocols != 3 || got.SupportingSessions != 6 {
		t.Fatalf("unexpected multi-state assessment: %+v", got)
	}
}

func TestAssessMultiStateEncodingsRejectsSingleSessionAndIncompleteReturn(t *testing.T) {
	items := completeStateTestSession(8, 30, "gear_1", 1)
	items = append(items, completeStateTestSession(8, 30, "gear_2", 2)...)
	items = append(items, completeStateTestSession(8, 30, "gear_3", 3)...)
	if _, exists := assessMultiStateEncodings(items)[8]; exists {
		t.Fatal("single-session state mappings must not be promoted")
	}

	items = nil
	for index, state := range []uint64{1,2,3} {
		protocol := fmt.Sprintf("gear_%d", index+1)
		for _, session := range []int64{30,31} {
			phases := completeStateTestSession(8, session, protocol, state)
			phases[4].ValueCounts = json.RawMessage(`{"1":20}`)
			phases[4].FirstValue = 1
			phases[4].LastValue = 1
			items = append(items, phases...)
		}
	}
	if _, exists := assessMultiStateEncodings(items)[8]; exists {
		t.Fatal("a sequence that does not return to baseline must be rejected")
	}
}
