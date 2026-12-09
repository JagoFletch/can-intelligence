package main

import (
	"testing"
	"time"
)

func relationshipTestObservation(candidate, message, session int64, canID string, events []signalTransitionEvent) signalContextObservation {
	return signalContextObservation{
		CandidateID:candidate,MessageID:message,CANID:canID,Format:"Standard",
		StartBit:0,BitLength:1,ContextType:"training",TrainingSessionID:session,
		PhaseKey:"hazards_observed_repeat_1",TimingValid:true,TransitionEvents:events,
	}
}

func relationshipTestEvents(offset float64) []signalTransitionEvent {
	return []signalTransitionEvent{
		{At: "2026-12-09T10:00:00.000Z",From:0,To:1},
		{At: "2026-12-09T10:00:01.000Z",From:1,To:0},
		{At: "2026-12-09T10:00:02.000Z",From:0,To:1},
	}
}

func shiftedRelationshipEvents(base []signalTransitionEvent, seconds float64) []signalTransitionEvent {
	result:=make([]signalTransitionEvent,len(base))
	for i,event:=range base {
		at,_:=time.Parse(time.RFC3339Nano,event.At)
		result[i]=signalTransitionEvent{At:at.Add(time.Duration(seconds*float64(time.Second))).Format(time.RFC3339Nano),From:event.From,To:event.To}
	}
	return result
}

func TestAssessSignalRelationshipsFindsRepeatableLeadLag(t *testing.T) {
	var observations []signalContextObservation
	for _,session:=range []int64{11,12} {
		a:=relationshipTestEvents(0)
		b:=shiftedRelationshipEvents(a,0.12)
		observations=append(observations,
			relationshipTestObservation(1,100,session,"0x100",a),
			relationshipTestObservation(2,200,session,"0x200",b))
	}
	got:=assessSignalRelationships(observations)
	if len(got)!=1 {t.Fatalf("expected one relationship, got %+v",got)}
	if got[0].Relationship!="a_precedes_b" || got[0].SupportingSessions!=2 || got[0].MatchedTransitions!=6 {
		t.Fatalf("unexpected lead-lag relationship: %+v",got[0])
	}
	if got[0].MeanLagSeconds<0.11||got[0].MeanLagSeconds>0.13 {
		t.Fatalf("unexpected mean lag: %v",got[0].MeanLagSeconds)
	}
}

func TestAssessSignalRelationshipsKeepsSingleSessionAsCandidate(t *testing.T) {
	a:=relationshipTestEvents(0)
	b:=shiftedRelationshipEvents(a,0.1)
	got:=assessSignalRelationships([]signalContextObservation{
		relationshipTestObservation(1,100,11,"0x100",a),
		relationshipTestObservation(2,200,11,"0x200",b),
	})
	if len(got)!=1||got[0].SupportingSessions!=1 {
		t.Fatalf("single-session relationship should remain a candidate: %+v",got)
	}
}

func TestAssessSignalRelationshipsRejectsTruncatedOrInvalidTiming(t *testing.T) {
	a:=relationshipTestEvents(0)
	b:=shiftedRelationshipEvents(a,0.1)
	first:=relationshipTestObservation(1,100,11,"0x100",a)
	second:=relationshipTestObservation(2,200,11,"0x200",b)
	first.TransitionEventsTruncated=true
	if got:=assessSignalRelationships([]signalContextObservation{first,second});len(got)!=0 {
		t.Fatalf("truncated event history was used: %+v",got)
	}
	first.TransitionEventsTruncated=false
	first.TimingValid=false
	if got:=assessSignalRelationships([]signalContextObservation{first,second});len(got)!=0 {
		t.Fatalf("invalid timing was used: %+v",got)
	}
}


func TestAssessSignalRelationshipsFlagsConflictingIndependentSessions(t *testing.T) {
	var observations []signalContextObservation
	for _,session:=range []int64{11,12} {
		a:=relationshipTestEvents(0)
		b:=shiftedRelationshipEvents(a,0.12)
		observations=append(observations,
			relationshipTestObservation(1,100,session,"0x100",a),
			relationshipTestObservation(2,200,session,"0x200",b))
	}
	a:=relationshipTestEvents(0)
	b:=shiftedRelationshipEvents(a,-0.12)
	observations=append(observations,
		relationshipTestObservation(1,100,13,"0x100",a),
		relationshipTestObservation(2,200,13,"0x200",b))
	got:=assessSignalRelationships(observations)
	if len(got)!=1 || got[0].EvidenceStatus!="inconsistent" || got[0].ObservedSessions!=3 {
		t.Fatalf("conflicting session evidence was not flagged: %+v",got)
	}
}


func TestAssessSignalRelationshipsKeepsControlledPhasesSeparate(t *testing.T) {
	var observations []signalContextObservation
	for _,session:=range []int64{11,12} {
		a:=relationshipTestObservation(1,100,session,"0x100",relationshipTestEvents(0))
		b:=relationshipTestObservation(2,200,session,"0x200",shiftedRelationshipEvents(relationshipTestEvents(0),0.1))
		observations=append(observations,a,b)
		a.PhaseKey="brake_observed_repeat_1"
		b.PhaseKey="brake_observed_repeat_1"
		observations=append(observations,a,b)
	}
	got:=assessSignalRelationships(observations)
	if len(got)!=2 {
		t.Fatalf("expected separate relationships for two controlled phases, got %+v",got)
	}
	if got[0].PhaseKey==got[1].PhaseKey {
		t.Fatalf("relationships from different phases were merged: %+v",got)
	}
}
