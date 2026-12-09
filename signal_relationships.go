package main

import (
	"math"
	"sort"
	"time"
)

const (
	maximumRelationshipLagSeconds = 2.0
	synchronousRelationshipWindowSeconds = 0.025
	minimumRelationshipMatchesPerSession = 2
)

type signalRelationship struct {
	CandidateAID int64 `json:"candidate_a_id"`
	CandidateBID int64 `json:"candidate_b_id"`
	CANIDA string `json:"can_id_a"`
	CANIDB string `json:"can_id_b"`
	FormatA string `json:"format_a"`
	FormatB string `json:"format_b"`
	MessageAID int64 `json:"message_id_a"`
	MessageBID int64 `json:"message_id_b"`
	StartBitA int `json:"start_bit_a"`
	StartBitB int `json:"start_bit_b"`
	BitLengthA int `json:"bit_length_a"`
	BitLengthB int `json:"bit_length_b"`
	PhaseKey string `json:"phase_key"`
	Relationship string `json:"relationship"`
	EvidenceStatus string `json:"evidence_status"`
	ObservedSessions int `json:"observed_sessions"`
	SupportingSessions int `json:"supporting_sessions"`
	MatchedTransitions int `json:"matched_transitions"`
	MeanLagSeconds float64 `json:"mean_lag_seconds"`
	StdDevLagSeconds float64 `json:"stddev_lag_seconds"`
	Reason string `json:"reason"`
	SupportingSessionIDs []int64 `json:"-"`
}

type relationshipPhaseKey struct {
	sessionID int64
	phaseKey string
}

type relationshipPairKey struct {
	candidateA int64
	candidateB int64
}

type relationshipGroupKey struct {
	pair relationshipPairKey
	phaseKey string
}

type relationshipMatch struct {
	kind string
	lag float64
}

type relationshipSessionEvidence struct {
	metadataA signalContextObservation
	metadataB signalContextObservation
	matches []relationshipMatch
}

type relationshipEvent struct {
	at time.Time
	index int
}

func parsedRelationshipEvents(item signalContextObservation) []relationshipEvent {
	if item.ContextType != "training" || item.TrainingSessionID <= 0 ||
		!item.TimingValid || item.TransitionEventsTruncated || len(item.TransitionEvents) < 2 {
		return nil
	}
	events := make([]relationshipEvent, 0, len(item.TransitionEvents))
	for index, event := range item.TransitionEvents {
		at, err := time.Parse(time.RFC3339Nano, event.At)
		if err != nil { return nil }
		if len(events) > 0 && !at.After(events[len(events)-1].at) { return nil }
		events = append(events, relationshipEvent{at:at,index:index})
	}
	return events
}

func matchSignalTransitions(a, b []relationshipEvent) []relationshipMatch {
	type possibleMatch struct {
		a, b int
		lag float64
		absolute float64
	}
	possible := make([]possibleMatch, 0)
	for ai, eventA := range a {
		for bi, eventB := range b {
			lag := eventB.at.Sub(eventA.at).Seconds()
			absolute := math.Abs(lag)
			if absolute <= maximumRelationshipLagSeconds {
				possible = append(possible, possibleMatch{a:ai,b:bi,lag:lag,absolute:absolute})
			}
		}
	}
	sort.Slice(possible, func(i,j int) bool {
		if possible[i].absolute == possible[j].absolute {
			return possible[i].a < possible[j].a
		}
		return possible[i].absolute < possible[j].absolute
	})
	usedA, usedB := make(map[int]bool), make(map[int]bool)
	matches := make([]relationshipMatch,0)
	for _, candidate := range possible {
		if usedA[candidate.a] || usedB[candidate.b] { continue }
		usedA[candidate.a], usedB[candidate.b] = true, true
		kind := "a_precedes_b"
		if candidate.absolute <= synchronousRelationshipWindowSeconds {
			kind = "synchronous"
		} else if candidate.lag < 0 {
			kind = "b_precedes_a"
		}
		matches = append(matches, relationshipMatch{kind:kind,lag:candidate.absolute})
	}
	return matches
}

func dominantRelationship(matches []relationshipMatch) (string, []relationshipMatch, bool) {
	counts := map[string]int{}
	for _, match := range matches { counts[match.kind]++ }
	kind, count := "", 0
	for candidate, n := range counts {
		if n > count { kind, count = candidate, n }
	}
	if count < minimumRelationshipMatchesPerSession || float64(count)/float64(len(matches)) < 0.8 {
		return "", nil, false
	}
	selected := make([]relationshipMatch,0,count)
	for _, match := range matches { if match.kind == kind { selected = append(selected,match) } }
	return kind, selected, true
}

// assessSignalRelationships only compares timestamped transitions from different
// CAN messages within the same controlled phase. It reports repeatable temporal
// association, not causation or a physical-function identity.
func assessSignalRelationships(observations []signalContextObservation) []signalRelationship {
	phaseGroups := make(map[relationshipPhaseKey][]signalContextObservation)
	for _, item := range observations {
		if item.ContextType != "training" || item.TrainingSessionID <= 0 { continue }
		if len(parsedRelationshipEvents(item)) < 2 { continue }
		key := relationshipPhaseKey{sessionID:item.TrainingSessionID,phaseKey:item.PhaseKey}
		phaseGroups[key] = append(phaseGroups[key],item)
	}

	byPairPhaseSession := make(map[relationshipGroupKey]map[int64]*relationshipSessionEvidence)
	for phaseKey, group := range phaseGroups {
		sort.Slice(group,func(i,j int)bool{return group[i].CandidateID<group[j].CandidateID})
		for i:=0;i<len(group);i++ {
			for j:=i+1;j<len(group);j++ {
				a,b:=group[i],group[j]
				if a.CandidateID==b.CandidateID || a.MessageID==b.MessageID { continue }
				matches:=matchSignalTransitions(parsedRelationshipEvents(a),parsedRelationshipEvents(b))
				if len(matches)<minimumRelationshipMatchesPerSession { continue }
				pair:=relationshipPairKey{candidateA:a.CandidateID,candidateB:b.CandidateID}
				key:=relationshipGroupKey{pair:pair,phaseKey:phaseKey.phaseKey}
				if byPairPhaseSession[key]==nil { byPairPhaseSession[key]=make(map[int64]*relationshipSessionEvidence) }
				evidence:=byPairPhaseSession[key][phaseKey.sessionID]
				if evidence==nil {
					evidence=&relationshipSessionEvidence{metadataA:a,metadataB:b}
					byPairPhaseSession[key][phaseKey.sessionID]=evidence
				}
				evidence.matches=append(evidence.matches,matches...)
			}
		}
	}

	result:=make([]signalRelationship,0)
	for groupKey,sessions:=range byPairPhaseSession {
		kindCounts:=make(map[string]int)
		sessionKinds:=make(map[int64]string)
		for sessionID,evidence:=range sessions {
			kind,_,ok:=dominantRelationship(evidence.matches)
			if ok { sessionKinds[sessionID]=kind; kindCounts[kind]++ }
		}
		winner,winnerCount:="",0
		tied:=false
		for kind,count:=range kindCounts {
			if count>winnerCount { winner,winnerCount,tied=kind,count,false
			} else if count==winnerCount { tied=true }
		}
		if winner=="" { continue }
		var metadataA,metadataB signalContextObservation
		var selected []relationshipMatch
		supportingIDs:=make([]int64,0,winnerCount)
		for sessionID,evidence:=range sessions {
			metadataA,metadataB=evidence.metadataA,evidence.metadataB
			kind,matches,ok:=dominantRelationship(evidence.matches)
			if ok&&kind==winner {
				selected=append(selected,matches...)
				supportingIDs=append(supportingIDs,sessionID)
			}
		}
		sort.Slice(supportingIDs,func(i,j int)bool{return supportingIDs[i]<supportingIDs[j]})
		if winnerCount<1 { continue }
		var total float64
		for _,match:=range selected { total+=match.lag }
		mean:=total/float64(len(selected))
		var squared float64
		for _,match:=range selected { delta:=match.lag-mean; squared+=delta*delta }
		stddev:=math.Sqrt(squared/float64(len(selected)))
		observedSessions:=len(sessions)
		evidenceStatus:="candidate"
		relation:=winner
		reason:="Transitions show the same temporal association in one independent completed session. This is a candidate relationship, not proof of causation."
		if tied || float64(winnerCount)/float64(observedSessions)<0.5 {
			relation="mixed"
			evidenceStatus="inconsistent"
			reason="Independent sessions do not establish one dominant transition direction. The relationship is inconsistent."
		} else if winnerCount>=2 && float64(winnerCount)/float64(observedSessions)>=0.8 {
			evidenceStatus="repeatable"
			reason="The same transition relationship recurred in independent completed sessions for this controlled test phase. Temporal association does not establish causation or identify the transmitting module."
		} else if winnerCount<observedSessions {
			evidenceStatus="inconsistent"
			reason="Different independent sessions show conflicting transition directions or timing patterns. The relationship is not considered repeatable."
		}
		result=append(result,signalRelationship{
			CandidateAID:metadataA.CandidateID,CandidateBID:metadataB.CandidateID,
			CANIDA:metadataA.CANID,CANIDB:metadataB.CANID,FormatA:metadataA.Format,FormatB:metadataB.Format,
			MessageAID:metadataA.MessageID,MessageBID:metadataB.MessageID,
			StartBitA:metadataA.StartBit,StartBitB:metadataB.StartBit,
			BitLengthA:metadataA.BitLength,BitLengthB:metadataB.BitLength,
			PhaseKey:groupKey.phaseKey,Relationship:relation,EvidenceStatus:evidenceStatus,ObservedSessions:observedSessions,
			SupportingSessions:winnerCount,MatchedTransitions:len(selected),
			MeanLagSeconds:mean,StdDevLagSeconds:stddev,Reason:reason,SupportingSessionIDs:supportingIDs,
		})
	}
	sort.Slice(result,func(i,j int)bool{
		if result[i].SupportingSessions==result[j].SupportingSessions {
			if result[i].PhaseKey==result[j].PhaseKey { return result[i].MatchedTransitions>result[j].MatchedTransitions }
			return result[i].PhaseKey<result[j].PhaseKey
		}
		return result[i].SupportingSessions>result[j].SupportingSessions
	})
	return result
}
