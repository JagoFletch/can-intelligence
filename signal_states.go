package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const minimumStateEncodingSamples = 20

type signalStateEncodingAssessment struct {
	Classification string
	Reason string
	StateCount int
	SupportingProtocols int
	SupportingSessions int
	StateMap string
}

type signalStateProtocolKey struct {
	CandidateID int64
	Protocol string
}

type signalStateSessionKey struct {
	signalStateProtocolKey
	SessionID int64
}

type signalStateSessionEvidence struct {
	baseline uint64
	target uint64
	complete bool
}

func stableObservedState(item signalContextObservation, expected uint64) bool {
	var counts map[string]int
	if json.Unmarshal(item.ValueCounts, &counts) != nil { return false }
	values := parseValueCounts(counts)
	return item.SampleCount >= minimumStateEncodingSamples &&
		len(values) == 1 && values[expected] > 0 &&
		item.FirstValue == expected && item.LastValue == expected &&
		item.TransitionCount == 0 &&
		item.LeadingRunFraction >= 0.8 && item.TrailingRunFraction >= 0.8
}

func stateTransitionTo(item signalContextObservation, from, to uint64) bool {
	var counts map[string]int
	if json.Unmarshal(item.ValueCounts, &counts) != nil { return false }
	values := parseValueCounts(counts)
	_, fromSeen := values[from]
	_, toSeen := values[to]
	return item.SampleCount >= minimumStateEncodingSamples &&
		from != to && fromSeen && toSeen &&
		item.TransitionCount > 0 && item.LastValue == to &&
		item.TrailingRunFraction >= 0.8
}

func stateValueCounts(item signalContextObservation) map[uint64]int {
	var counts map[string]int
	if json.Unmarshal(item.ValueCounts, &counts) != nil { return nil }
	return parseValueCounts(counts)
}

// assessMultiStateEncodings combines repeated, stable states across related
// guided exercises. Each state must be selected and returned twice, and the
// same mapping must recur in independent sessions. It reports numeric state
// encodings only; it does not assign gear, door, or other physical labels.
func assessMultiStateEncodings(observations []signalContextObservation) map[int64]signalStateEncodingAssessment {
	bySession := make(map[signalStateSessionKey]map[string]signalContextObservation)
	for _, item := range observations {
		if item.ContextType != "training" || item.TrainingSessionID <= 0 ||
			item.Protocol == "" || item.BitLength < 2 ||
			!strings.HasPrefix(item.Protocol, "gear_") {
			continue
		}
		key := signalStateSessionKey{
			signalStateProtocolKey: signalStateProtocolKey{CandidateID:item.CandidateID, Protocol:item.Protocol},
			SessionID:item.TrainingSessionID,
		}
		if bySession[key] == nil { bySession[key] = make(map[string]signalContextObservation) }
		bySession[key][item.PhaseKey] = item
	}

	perProtocol := make(map[signalStateProtocolKey]map[int64]signalStateSessionEvidence)
	for key, phases := range bySession {
		baseline, baselineOK := phases[key.Protocol+"_baseline"]
		if !baselineOK { continue }
		baselineValues := stateValueCounts(baseline)
		if len(baselineValues) != 1 { continue }
		var baselineValue uint64
		for value := range baselineValues { baselineValue = value }
		if !stableObservedState(baseline, baselineValue) { continue }

		var targetValue uint64
		complete := true
		for repetition := 1; repetition <= 2; repetition++ {
			suffix := fmt.Sprintf("_repeat_%d", repetition)
			action, actionOK := phases[key.Protocol+"_action"+suffix]
			observed, observedOK := phases[key.Protocol+"_observed"+suffix]
			returning, returnOK := phases[key.Protocol+"_return"+suffix]
			returned, returnedOK := phases[key.Protocol+"_returned"+suffix]
			if !actionOK || !observedOK || !returnOK || !returnedOK {
				complete = false
				break
			}
			values := stateValueCounts(observed)
			if len(values) != 1 {
				complete = false
				break
			}
			var observedValue uint64
			for value := range values { observedValue = value }
			if observedValue == baselineValue ||
				!stableObservedState(observed, observedValue) ||
				!stateTransitionTo(action, baselineValue, observedValue) ||
				!stateTransitionTo(returning, observedValue, baselineValue) ||
				!stableObservedState(returned, baselineValue) {
				complete = false
				break
			}
			if repetition == 1 { targetValue = observedValue } else if targetValue != observedValue {
				complete = false
				break
			}
		}
		if perProtocol[key.signalStateProtocolKey] == nil { perProtocol[key.signalStateProtocolKey] = make(map[int64]signalStateSessionEvidence) }
		perProtocol[key.signalStateProtocolKey][key.SessionID] = signalStateSessionEvidence{baseline:baselineValue,target:targetValue,complete:complete}
	}

	type protocolAggregate struct {
		baseline *uint64
		targets map[uint64]int
		totalSessions int
	}
	protocolAggregates := make(map[signalStateProtocolKey]*protocolAggregate)
	for key, sessions := range perProtocol {
		current := &protocolAggregate{targets:make(map[uint64]int)}
		for _, evidence := range sessions {
			if !evidence.complete { continue }
			if current.baseline == nil {
				value := evidence.baseline
				current.baseline = &value
			}
			if *current.baseline != evidence.baseline { continue }
			current.targets[evidence.target]++
			current.totalSessions++
		}
		protocolAggregates[key] = current
	}

	type candidateAggregate struct {
		baseline *uint64
		states map[uint64]map[string]int
	}
	aggregates := make(map[int64]*candidateAggregate)
	for key, protocol := range protocolAggregates {
		if protocol.baseline == nil || protocol.totalSessions < 2 || len(protocol.targets) != 1 {
			continue
		}
		var target uint64
		for value := range protocol.targets { target = value }
		aggregate := aggregates[key.CandidateID]
		if aggregate == nil {
			aggregate = &candidateAggregate{states:make(map[uint64]map[string]int)}
			aggregates[key.CandidateID] = aggregate
		}
		if aggregate.baseline == nil {
			value := *protocol.baseline
			aggregate.baseline = &value
		}
		if *aggregate.baseline != *protocol.baseline { continue }
		if aggregate.states[target] == nil { aggregate.states[target] = make(map[string]int) }
		aggregate.states[target][key.Protocol] = protocol.totalSessions
	}

	result := make(map[int64]signalStateEncodingAssessment)
	for candidateID, aggregate := range aggregates {
		if aggregate.baseline == nil { continue }
		stateMap := make([]string, 0)
		distinct := map[uint64]bool{*aggregate.baseline:true}
		repeatableProtocols := 0
		supportingSessions := 0
		for value, protocols := range aggregate.states {
			for protocol, sessions := range protocols {
				if sessions >= 2 {
					repeatableProtocols++
					supportingSessions += sessions
					distinct[value] = true
					stateMap = append(stateMap, fmt.Sprintf("%d=%s", value, protocol))
				}
			}
		}
		if len(distinct) < 3 || repeatableProtocols < 2 { continue }
		sort.Strings(stateMap)
		result[candidateID] = signalStateEncodingAssessment{
			Classification:"repeatable_multistate_encoding",
			Reason:fmt.Sprintf("The same multi-bit signal has a stable baseline and at least %d distinct repeatable states across %d guided protocols, each reproduced in independent sessions. Numeric state associations are shown without assigning physical meanings.", len(distinct), repeatableProtocols),
			StateCount:len(distinct),
			SupportingProtocols:repeatableProtocols,
			SupportingSessions:supportingSessions,
			StateMap:strings.Join(stateMap, "; "),
		}
	}
	return result
}
