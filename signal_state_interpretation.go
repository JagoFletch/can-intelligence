package main

import (
	"fmt"
	"sort"
	"strings"
)

type signalStateInterpretation struct {
	CandidateID int64 `json:"candidate_id"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	Protocol string `json:"protocol"`
	ProtocolTitle string `json:"protocol_title"`
	BaselineLabel string `json:"baseline_label"`
	ActionLabel string `json:"action_label"`
	ReturnLabel string `json:"return_label"`
	Classification string `json:"classification"`
	BaselineValue uint64 `json:"baseline_value"`
	ActionValue uint64 `json:"action_value"`
	SupportingSessions int `json:"supporting_sessions"`
	ObservedCompleteSessions int `json:"observed_complete_sessions"`
	ConflictingSessions int `json:"conflicting_sessions"`
	Repetitions int `json:"repetitions"`
	Reason string `json:"reason"`
}

type signalStateInterpretationKey struct {
	CandidateID int64
	Protocol string
}

type signalStateInterpretationSessionKey struct {
	signalStateInterpretationKey
	SessionID int64
}

type signalStateInterpretationPair struct {
	baseline uint64
	action uint64
}

type signalStateInterpretationSession struct {
	pair signalStateInterpretationPair
	complete bool
}

// assessSignalStateInterpretations recognises a repeated, stable state change
// during the action portion of a guided exercise, followed by a return to the
// original state. It works with single-bit and multi-bit candidates and makes
// no assumptions about the physical function represented by a protocol.
func assessSignalStateInterpretations(observations []signalContextObservation) []signalStateInterpretation {
	bySession := make(map[signalStateInterpretationSessionKey]map[string]signalContextObservation)
	metadata := make(map[signalStateInterpretationKey]signalContextObservation)
	for _, item := range observations {
		if item.ContextType != "training" || item.TrainingSessionID <= 0 ||
			item.Protocol == "" || item.Protocol == vehicleBaselineProtocolKey {
			continue
		}
		key := signalStateInterpretationKey{CandidateID:item.CandidateID, Protocol:item.Protocol}
		sessionKey := signalStateInterpretationSessionKey{signalStateInterpretationKey:key, SessionID:item.TrainingSessionID}
		if bySession[sessionKey] == nil {
			bySession[sessionKey] = make(map[string]signalContextObservation)
		}
		bySession[sessionKey][item.PhaseKey] = item
		metadata[key] = item
	}

	sessionResults := make(map[signalStateInterpretationKey][]signalStateInterpretationSession)
	for sessionKey, phases := range bySession {
		protocol := sessionKey.Protocol
		baseline, baselineOK := phases[protocol+"_baseline"]
		if !baselineOK || !stableObservedState(baseline, baseline.FirstValue) {
			continue
		}
		baselineValues := stateValueCounts(baseline)
		if len(baselineValues) != 1 {
			continue
		}
		var baselineValue uint64
		for value := range baselineValues { baselineValue = value }
		pair := signalStateInterpretationPair{baseline:baselineValue}
		complete := true
		for repetition := 1; repetition <= 2; repetition++ {
			suffix := fmt.Sprintf("_repeat_%d", repetition)
			action, actionOK := phases[protocol+"_action"+suffix]
			observed, observedOK := phases[protocol+"_observed"+suffix]
			returning, returnOK := phases[protocol+"_return"+suffix]
			returned, returnedOK := phases[protocol+"_returned"+suffix]
			if !actionOK || !observedOK || !returnOK || !returnedOK {
				complete = false
				break
			}
			values := stateValueCounts(observed)
			if len(values) != 1 {
				complete = false
				break
			}
			var actionValue uint64
			for value := range values { actionValue = value }
			if actionValue == baselineValue ||
				!stableObservedState(observed, actionValue) ||
				!stateTransitionTo(action, baselineValue, actionValue) ||
				!stateTransitionTo(returning, actionValue, baselineValue) ||
				!stableObservedState(returned, baselineValue) {
				complete = false
				break
			}
			if repetition == 1 {
				pair.action = actionValue
			} else if pair.action != actionValue {
				complete = false
				break
			}
		}
		sessionResults[sessionKey.signalStateInterpretationKey] = append(
			sessionResults[sessionKey.signalStateInterpretationKey],
			signalStateInterpretationSession{pair:pair, complete:complete},
		)
	}

	result := make([]signalStateInterpretation, 0)
	for key, sessions := range sessionResults {
		item := metadata[key]
		assessment := signalStateInterpretation{
			CandidateID:key.CandidateID, CANID:item.CANID, Format:item.Format,
			StartBit:item.StartBit, BitLength:item.BitLength, Protocol:key.Protocol,
			ProtocolTitle:key.Protocol, Repetitions:2,
		}
		if definition, ok := trainingProtocols[key.Protocol]; ok {
			assessment.ProtocolTitle = definition.Title
			for _, phase := range definition.Phases {
				switch phase.Key {
				case key.Protocol+"_baseline":
					assessment.BaselineLabel = phase.Label
				case key.Protocol+"_action_repeat_1":
					assessment.ActionLabel = strings.TrimSuffix(phase.Label, " · repetition 1")
				case key.Protocol+"_return_repeat_1":
					assessment.ReturnLabel = strings.TrimSuffix(phase.Label, " · repetition 1")
				}
			}
		}
		pairCounts := make(map[signalStateInterpretationPair]int)
		for _, session := range sessions {
			if !session.complete { continue }
			assessment.ObservedCompleteSessions++
			pairCounts[session.pair]++
		}
		if assessment.ObservedCompleteSessions == 0 {
			continue
		}
		pairs := make([]signalStateInterpretationPair, 0, len(pairCounts))
		for pair := range pairCounts { pairs = append(pairs, pair) }
		sort.Slice(pairs, func(i,j int) bool {
			if pairs[i].baseline == pairs[j].baseline { return pairs[i].action < pairs[j].action }
			return pairs[i].baseline < pairs[j].baseline
		})
		best := pairs[0]
		for _, pair := range pairs {
			if pairCounts[pair] > pairCounts[best] { best = pair }
		}
		assessment.BaselineValue = best.baseline
		assessment.ActionValue = best.action
		assessment.SupportingSessions = pairCounts[best]
		assessment.ConflictingSessions = assessment.ObservedCompleteSessions - assessment.SupportingSessions
		switch {
		case assessment.ConflictingSessions > 0:
			assessment.Classification = "inconsistent_state_mapping"
			assessment.Reason = fmt.Sprintf("Complete two-repetition state cycles were found in %d independent sessions, but %d sessions used a different baseline/action value mapping. No single state interpretation is promoted.", assessment.ObservedCompleteSessions, assessment.ConflictingSessions)
		case assessment.SupportingSessions >= 2:
			assessment.Classification = "repeatable_state_mapping"
			assessment.Reason = fmt.Sprintf("The signal moved from numeric state %d to %d during both action repetitions, then returned to %d. The same complete mapping was reproduced in %d independent sessions. This identifies an exercise-associated state transition, not the physical function or source module.", best.baseline, best.action, best.baseline, assessment.SupportingSessions)
		default:
			assessment.Classification = "state_mapping_candidate"
			assessment.Reason = fmt.Sprintf("Both action and return cycles showed a stable transition from %d to %d and back in one independent session. A second session is needed for repeatable interpretation.", best.baseline, best.action)
		}
		result = append(result, assessment)
	}
	sort.Slice(result, func(i,j int) bool {
		rank := func(classification string) int {
			switch classification {
			case "repeatable_state_mapping": return 0
			case "state_mapping_candidate": return 1
			case "inconsistent_state_mapping": return 2
			default: return 3
			}
		}
		if rank(result[i].Classification) == rank(result[j].Classification) {
			if result[i].SupportingSessions == result[j].SupportingSessions {
				if result[i].CANID == result[j].CANID { return result[i].StartBit < result[j].StartBit }
				return result[i].CANID < result[j].CANID
			}
			return result[i].SupportingSessions > result[j].SupportingSessions
		}
		return rank(result[i].Classification) < rank(result[j].Classification)
	})
	return result
}
