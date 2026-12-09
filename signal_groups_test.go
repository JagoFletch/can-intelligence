package main

import "testing"

func repeatableGroupEdge(a,b int64,canA,canB,phase string,sessions ...int64) signalRelationship {
	return signalRelationship{
		CandidateAID:a,CandidateBID:b,CANIDA:canA,CANIDB:canB,
		FormatA:"Standard",FormatB:"Standard",StartBitA:0,StartBitB:1,
		BitLengthA:1,BitLengthB:1,PhaseKey:phase,
		EvidenceStatus:"repeatable",Relationship:"a_precedes_b",SupportingSessions:len(sessions),
		SupportingSessionIDs:sessions,
	}
}

func TestDiscoverSignalGroupsRequiresThreeSignalsAndRepeatedLinks(t *testing.T) {
	relationships:=[]signalRelationship{
		repeatableGroupEdge(1,2,"0x100","0x200","hazards_observed_repeat_1",11,12),
		repeatableGroupEdge(2,3,"0x200","0x300","hazards_observed_repeat_1",11,12),
	}
	got:=discoverSignalGroups(relationships)
	if len(got)!=1 { t.Fatalf("expected one group, got %+v",got) }
	if len(got[0].Members)!=3 || got[0].SupportingSessions!=2 || got[0].RelationshipCount!=2 {
		t.Fatalf("unexpected group: %+v",got[0])
	}
    if got[0].Members[0].TemporalRole!="Earlier-changing signal" ||
        got[0].Members[1].TemporalRole!="Mixed timing" ||
        got[0].Members[2].TemporalRole!="Later-changing signal" {
        t.Fatalf("unexpected temporal roles: %+v",got[0].Members)
    }
}

func TestDiscoverSignalGroupsRejectsLinksWithoutCommonSessions(t *testing.T) {
	relationships:=[]signalRelationship{
		repeatableGroupEdge(1,2,"0x100","0x200","hazards_observed_repeat_1",11,12),
		repeatableGroupEdge(2,3,"0x200","0x300","hazards_observed_repeat_1",13,14),
	}
	if got:=discoverSignalGroups(relationships);len(got)!=0 {
		t.Fatalf("group with no common supporting sessions was accepted: %+v",got)
	}
}

func TestDiscoverSignalGroupsKeepsTestPhasesSeparate(t *testing.T) {
	relationships:=[]signalRelationship{
		repeatableGroupEdge(1,2,"0x100","0x200","hazards_observed_repeat_1",11,12),
		repeatableGroupEdge(2,3,"0x200","0x300","brake_observed_repeat_1",11,12),
	}
	if got:=discoverSignalGroups(relationships);len(got)!=0 {
		t.Fatalf("signals from different test phases were combined: %+v",got)
	}
}

func TestDiscoverSignalGroupsRejectsCandidateRelationships(t *testing.T) {
	edge:=repeatableGroupEdge(1,2,"0x100","0x200","hazards_observed_repeat_1",11,12)
	edge.EvidenceStatus="candidate"
	if got:=discoverSignalGroups([]signalRelationship{edge});len(got)!=0 {
		t.Fatalf("candidate relationship was used to form a group: %+v",got)
	}
}
