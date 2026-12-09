package main

import "testing"

func behaviourAttribution(id int64, classification string, baselineActive bool) signalEventAttribution {
	return signalEventAttribution{CandidateID:id, Classification:classification, BaselineActive:baselineActive}
}

func TestBehaviourModelRanksStrongActionAssociatedSignal(t *testing.T) {
	observations:=[]signalContextObservation{
		{CandidateID:1,CANID:"0x123",Format:"Standard",StartBit:2,BitLength:1,ContextType:"training",Protocol:"brake",TrainingSessionID:10},
		{CandidateID:1,ContextType:"training",Protocol:"brake",TrainingSessionID:11,MomentaryPulseClassification:"repeatable_momentary_pulse"},
	}
	got:=assessVehicleBehaviourHypotheses(observations,[]signalEventAttribution{behaviourAttribution(1,"event_specific_repeatable",false)},nil,nil,nil)
	if len(got)!=1 || got[0].Classification!="strong_action_associated_signal" || got[0].EvidenceTier!="strong" { t.Fatalf("unexpected strong hypothesis: %+v",got) }
}

func TestBehaviourModelBaselineConfounderOverridesPositiveTestEvidence(t *testing.T) {
	observations:=[]signalContextObservation{{CandidateID:2,CANID:"0x124",ContextType:"training",Protocol:"hazards",TrainingSessionID:1}}
	got:=assessVehicleBehaviourHypotheses(observations,[]signalEventAttribution{behaviourAttribution(2,"event_specific_repeatable",true)},nil,nil,nil)
	if got[0].Classification!="background_confounded" { t.Fatalf("baseline confounder must take precedence: %+v",got[0]) }
}

func TestBehaviourModelLaterSignalIsPossibleDownstreamResponse(t *testing.T) {
	observations:=[]signalContextObservation{{CandidateID:3,CANID:"0x125",ContextType:"training",Protocol:"brake",TrainingSessionID:1}}
	relationships:=[]signalRelationship{{CandidateAID:3,CandidateBID:4,EvidenceStatus:"repeatable"}}
	groups:=[]signalGroup{{ID:"brake:3-4-5",Members:[]signalGroupMember{{CandidateID:3,TemporalRole:"Later-changing signal"}}}}
	got:=assessVehicleBehaviourHypotheses(observations,nil,nil,relationships,groups)
	if got[0].Classification!="possible_downstream_or_status_response" { t.Fatalf("expected downstream/status hypothesis: %+v",got[0]) }
}

func TestBehaviourModelSynchronousSignalRemainsSharedParticipant(t *testing.T) {
	observations:=[]signalContextObservation{{CandidateID:5,CANID:"0x126"}}
	relationships:=[]signalRelationship{{CandidateAID:5,CandidateBID:6,EvidenceStatus:"repeatable"}}
	groups:=[]signalGroup{{ID:"brake:5-6-7",Members:[]signalGroupMember{{CandidateID:5,TemporalRole:"Near-synchronous participant"}}}}
	got:=assessVehicleBehaviourHypotheses(observations,nil,nil,relationships,groups)
	if got[0].Classification!="shared_event_participant" { t.Fatalf("expected shared participant: %+v",got[0]) }
}

func TestBehaviourModelConflictingMappingsAreNeverPromoted(t *testing.T) {
	observations:=[]signalContextObservation{{CandidateID:7,CANID:"0x127"}}
	states:=[]signalStateInterpretation{{CandidateID:7,Classification:"inconsistent_state_mapping"}}
	got:=assessVehicleBehaviourHypotheses(observations,nil,states,nil,nil)
	if got[0].Classification!="inconsistent_state_mapping" || got[0].EvidenceTier!="conflicted" { t.Fatalf("conflict should be explicit: %+v",got[0]) }
}

func TestBehaviourModelInsufficientEvidenceStaysUnresolved(t *testing.T) {
	got:=assessVehicleBehaviourHypotheses([]signalContextObservation{{CandidateID:8,CANID:"0x128"}},nil,nil,nil,nil)
	if got[0].Classification!="insufficient_evidence" || got[0].EvidenceTier!="insufficient" { t.Fatalf("insufficient evidence should not be promoted: %+v",got[0]) }
}

func TestBehaviourModelDoesNotCreateGroupsWithoutRepeatableEvidence(t *testing.T) {
	observations:=[]signalContextObservation{{CandidateID:9,CANID:"0x129"}}
	relationships:=[]signalRelationship{{CandidateAID:9,CandidateBID:10,EvidenceStatus:"candidate"}}
	groups:=[]signalGroup{{ID:"weak-group",Members:[]signalGroupMember{{CandidateID:9,TemporalRole:"Later-changing signal"}}}}
	got:=assessVehicleBehaviourHypotheses(observations,nil,nil,relationships,groups)
	if got[0].RepeatableRelationships!=0 || got[0].Classification!="insufficient_evidence" { t.Fatalf("weak evidence must not form a behaviour hypothesis: %+v",got[0]) }
}
