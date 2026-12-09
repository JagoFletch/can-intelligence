package main

import (
	"encoding/json"
	"fmt"
)

type controlCycleAssessment struct {
	Classification string
	Reason string
	SupportingSessions int
	ConfirmedSessions int
	Repetitions int
	EvidenceScore float64
}

func stableBinaryPhaseAt(phase binaryPhaseEvidence, value uint64) bool {
	values := valueSet(phase.Counts)
	_, containsValue := values[value]
	return phase.SampleCount >= minimumSignalSamples &&
		len(values) == 1 && containsValue &&
		phase.FirstValue == value && phase.LastValue == value &&
		phase.TransitionCount == 0 &&
		phase.LeadingRunFraction >= 0.8 && phase.TrailingRunFraction >= 0.8
}

func phaseTransitionsToState(phase binaryPhaseEvidence, from, to uint64) bool {
	values := valueSet(phase.Counts)
	_, fromObserved := values[from]
	_, toObserved := values[to]
	return phase.SampleCount >= minimumSignalSamples &&
		fromObserved && toObserved && from != to &&
		phase.TransitionCount > 0 && phase.LastValue == to &&
		phase.TrailingRunFraction >= 0.8
}

// assessRepeatedControlCycle checks the complete baseline -> action -> held
// state -> return -> baseline sequence for both repetitions of a guided test.
// It only establishes a reproducible two-state control cycle, never a physical
// vehicle-function label.
func assessRepeatedControlCycle(bitLength int, protocol string, phases map[string]binaryPhaseEvidence) controlCycleAssessment {
	result := controlCycleAssessment{
		Classification: "insufficient_sequence_evidence",
		Reason: "The complete repeated control sequence is not available with sufficient samples.",
	}
	if bitLength != 1 {
		result.Classification = "not_binary"
		result.Reason = "Control-cycle classification is currently limited to individual bits."
		return result
	}
	if protocol == "" {
		result.Reason = "The source training protocol is unavailable."
		return result
	}
	baseline, ok := phases[protocol+"_baseline"]
	if !ok || baseline.SampleCount < minimumSignalSamples {
		return result
	}
	baselineValues := valueSet(baseline.Counts)
	if len(baselineValues) != 1 {
		result.Classification = "unstable_control_baseline"
		result.Reason = "The exercise's own untouched baseline is not a stable binary state."
		return result
	}
	var baselineValue uint64
	for value := range baselineValues { baselineValue = value }
	changedValue := uint64(1) - baselineValue

	for repetition := 1; repetition <= 2; repetition++ {
		suffix := fmt.Sprintf("_repeat_%d", repetition)
		action, actionOK := phases[protocol+"_action"+suffix]
		observed, observedOK := phases[protocol+"_observed"+suffix]
		returning, returnOK := phases[protocol+"_return"+suffix]
		returned, returnedOK := phases[protocol+"_returned"+suffix]
		if !actionOK || !observedOK || !returnOK || !returnedOK {
			result.Reason = fmt.Sprintf("Repetition %d is missing one or more action, held-state or return phases.", repetition)
			return result
		}
		if !phaseTransitionsToState(action, baselineValue, changedValue) ||
			!stableBinaryPhaseAt(observed, changedValue) ||
			!phaseTransitionsToState(returning, changedValue, baselineValue) ||
			!stableBinaryPhaseAt(returned, baselineValue) {
			result.Classification = "incomplete_control_cycle"
			result.Reason = fmt.Sprintf("Repetition %d does not show a stable change from baseline to the opposite state and a stable return.", repetition)
			return result
		}
	}
	result.Classification = "control_cycle_candidate"
	result.Reason = "Both repetitions show a stable baseline, a changed state during the action, a stable held state, and a return to the original state. This is a complete behavioural cycle, not yet a physical-function identification."
	result.Repetitions = 2
	result.EvidenceScore = 75
	return result
}


type controlSequenceKey struct {
	CandidateID int64
	Protocol string
}
type controlSequenceSessionKey struct {
	controlSequenceKey
	SessionID int64
}

func assessSignalControlSequences(observations []signalContextObservation) map[controlSequenceKey]controlCycleAssessment {
	bySession := make(map[controlSequenceSessionKey]map[string]binaryPhaseEvidence)
	bitLengths := make(map[controlSequenceKey]int)
	for _, item := range observations {
		if item.ContextType != "training" || item.TrainingSessionID <= 0 || item.Protocol == "" || item.BitLength != 1 {
			continue
		}
		var rawCounts map[string]int
		if err := json.Unmarshal(item.ValueCounts, &rawCounts); err != nil { continue }
		key := controlSequenceKey{CandidateID: item.CandidateID, Protocol: item.Protocol}
		sessionKey := controlSequenceSessionKey{controlSequenceKey: key, SessionID: item.TrainingSessionID}
		if bySession[sessionKey] == nil { bySession[sessionKey] = make(map[string]binaryPhaseEvidence) }
		bySession[sessionKey][item.PhaseKey] = binaryPhaseEvidence{
			SessionID: item.TrainingSessionID,
			PhaseKey: item.PhaseKey,
			SampleCount: item.SampleCount,
			ChangeRate: item.ChangeRate,
			TransitionCount: item.TransitionCount,
			FirstValue: item.FirstValue,
			LastValue: item.LastValue,
			LeadingRunFraction: item.LeadingRunFraction,
			TrailingRunFraction: item.TrailingRunFraction,
			Counts: parseValueCounts(rawCounts),
		}
		bitLengths[key] = item.BitLength
	}

	type aggregate struct { supporting, confirmed int; lastReason string }
	aggregates := make(map[controlSequenceKey]aggregate)
	for sessionKey, phases := range bySession {
		assessment := assessRepeatedControlCycle(bitLengths[sessionKey.controlSequenceKey], sessionKey.Protocol, phases)
		if assessment.Classification == "insufficient_sequence_evidence" { continue }
		current := aggregates[sessionKey.controlSequenceKey]
		current.supporting++
		if assessment.Classification == "control_cycle_candidate" {
			current.confirmed++
		}
		current.lastReason = assessment.Reason
		aggregates[sessionKey.controlSequenceKey] = current
	}

	result := make(map[controlSequenceKey]controlCycleAssessment)
	for key, current := range aggregates {
		assessment := controlCycleAssessment{
			SupportingSessions: current.supporting,
			ConfirmedSessions: current.confirmed,
			Repetitions: 2,
		}
		switch {
		case current.confirmed == 0:
			assessment.Classification = "inconsistent_control_cycle"
			assessment.EvidenceScore = 35
			assessment.Reason = "The complete two-repetition sequence was available, but the expected stable state changes and returns were not reproduced. " + current.lastReason
		case current.confirmed == current.supporting && current.confirmed >= 2:
			assessment.Classification = "repeatable_control_cycle"
			assessment.EvidenceScore = 95
			assessment.Reason = fmt.Sprintf("Both complete control cycles were reproduced in all %d independent completed training sessions. Each cycle shows a stable baseline, changed state, held state and return. This is strong behavioural evidence, not a physical-function identification.", current.confirmed)
		case current.confirmed == current.supporting:
			assessment.Classification = "control_cycle_candidate"
			assessment.EvidenceScore = 75
			assessment.Reason = "Both complete control cycles were observed in one completed training session. Independent-session replication is still needed."
		default:
			assessment.Classification = "inconsistent_control_cycle"
			assessment.EvidenceScore = 50
			assessment.Reason = fmt.Sprintf("The complete sequence was available in %d sessions, but only %d reproduced both cycles. Further evidence is needed.", current.supporting, current.confirmed)
		}
		result[key] = assessment
	}
	return result
}
