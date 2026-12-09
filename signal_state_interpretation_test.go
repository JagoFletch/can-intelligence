package main

import (
	"encoding/json"
	"fmt"
	"testing"
)

func interpretationObservation(candidate int64, protocol, phase string, session int64, first, last uint64, transitions int64, counts map[string]int, leading, trailing float64) signalContextObservation {
	raw, _ := json.Marshal(counts)
	return signalContextObservation{
		CandidateID:candidate, CANID:"0x456", Format:"Standard", StartBit:8, BitLength:8,
		ContextType:"training", Protocol:protocol, PhaseKey:phase, TrainingSessionID:session,
		SampleCount:25, FirstValue:first, LastValue:last, TransitionCount:transitions,
		LeadingRunFraction:leading, TrailingRunFraction:trailing, ValueCounts:raw,
	}
}

func completeInterpretationSession(candidate int64, protocol string, session int64, baseline, action uint64) []signalContextObservation {
	return []signalContextObservation{
		interpretationObservation(candidate,protocol,protocol+"_baseline",session,baseline,baseline,0,map[string]int{jsonNumber(baseline):25},1,1),
		interpretationObservation(candidate,protocol,protocol+"_action_repeat_1",session,baseline,action,1,map[string]int{jsonNumber(baseline):2,jsonNumber(action):23},0.08,0.92),
		interpretationObservation(candidate,protocol,protocol+"_observed_repeat_1",session,action,action,0,map[string]int{jsonNumber(action):25},1,1),
		interpretationObservation(candidate,protocol,protocol+"_return_repeat_1",session,action,baseline,1,map[string]int{jsonNumber(action):2,jsonNumber(baseline):23},0.08,0.92),
		interpretationObservation(candidate,protocol,protocol+"_returned_repeat_1",session,baseline,baseline,0,map[string]int{jsonNumber(baseline):25},1,1),
		interpretationObservation(candidate,protocol,protocol+"_action_repeat_2",session,baseline,action,1,map[string]int{jsonNumber(baseline):2,jsonNumber(action):23},0.08,0.92),
		interpretationObservation(candidate,protocol,protocol+"_observed_repeat_2",session,action,action,0,map[string]int{jsonNumber(action):25},1,1),
		interpretationObservation(candidate,protocol,protocol+"_return_repeat_2",session,action,baseline,1,map[string]int{jsonNumber(action):2,jsonNumber(baseline):23},0.08,0.92),
		interpretationObservation(candidate,protocol,protocol+"_returned_repeat_2",session,baseline,baseline,0,map[string]int{jsonNumber(baseline):25},1,1),
	}
}

func jsonNumber(value uint64) string {
	return fmt.Sprintf("%d",value)
}

func TestSignalStateInterpretationRequiresIndependentRepetition(t *testing.T) {
	observations := append(completeInterpretationSession(1,"brake",10,0,42),completeInterpretationSession(1,"brake",11,0,42)...)
	got := assessSignalStateInterpretations(observations)
	if len(got)!=1 { t.Fatalf("expected one interpretation, got %d",len(got)) }
	if got[0].Classification!="repeatable_state_mapping" || got[0].BaselineValue!=0 || got[0].ActionValue!=42 || got[0].SupportingSessions!=2 {
		t.Fatalf("unexpected repeatable mapping: %+v",got[0])
	}
	if got[0].ProtocolTitle != "Brake pedal" || got[0].ActionLabel != "Press brake pedal" || got[0].ReturnLabel != "Release brake pedal" {
		t.Fatalf("guided phase labels were not resolved: %+v",got[0])
	}
}

func TestSignalStateInterpretationSingleSessionRemainsCandidate(t *testing.T) {
	got := assessSignalStateInterpretations(completeInterpretationSession(2,"door_open",20,1,3))
	if len(got)!=1 || got[0].Classification!="state_mapping_candidate" {
		t.Fatalf("single session should remain a candidate: %+v",got)
	}
}

func TestSignalStateInterpretationConflictingMappingsAreNotPromoted(t *testing.T) {
	observations := append(completeInterpretationSession(3,"gear_1",30,0,1),completeInterpretationSession(3,"gear_1",31,0,2)...)
	got := assessSignalStateInterpretations(observations)
	if len(got)!=1 || got[0].Classification!="inconsistent_state_mapping" || got[0].ConflictingSessions!=1 {
		t.Fatalf("conflicting state mappings must remain inconsistent: %+v",got)
	}
}

func TestSignalStateInterpretationRejectsIncompleteReturnCycle(t *testing.T) {
	observations := completeInterpretationSession(4,"clutch",40,0,1)
	for i := range observations {
		if observations[i].PhaseKey=="clutch_returned_repeat_2" {
			observations[i].TransitionCount=1
			observations[i].ValueCounts,_=json.Marshal(map[string]int{"0":12,"1":13})
			observations[i].LastValue=1
			observations[i].TrailingRunFraction=0.5
		}
	}
	if got:=assessSignalStateInterpretations(observations);len(got)!=0 {
		t.Fatalf("incomplete return cycle should not produce an interpretation: %+v",got)
	}
}
