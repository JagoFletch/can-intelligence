package main

import (
	"fmt"
	"strconv"
	"strings"
)

// binaryPhaseEvidence is one candidate's observed distribution in one
// completed training phase. Sessions are compared only within the same
// controlled phase and matching ignition-state reference.
type binaryPhaseEvidence struct {
	SessionID int64
	PhaseKey string
	SampleCount int64
	ChangeRate float64
	Counts map[uint64]int
}

type binarySignalAssessment struct {
	Classification string
	Reason string
	SupportingSessions int
	ChangedSessions int
	ConsistentSessions int
	EvidenceScore float64
}

func valueSet(counts map[uint64]int) map[uint64]struct{} {
	result := make(map[uint64]struct{}, len(counts))
	for value, count := range counts {
		if count > 0 {
			result[value] = struct{}{}
		}
	}
	return result
}

func sameValueSet(a, b map[uint64]struct{}) bool {
	if len(a) != len(b) { return false }
	for value := range a {
		if _, ok := b[value]; !ok { return false }
	}
	return true
}

// assessBinaryPhaseEvidence makes a phase-specific assessment. It deliberately
// separates proof of binary behaviour from identification of a physical
// vehicle function. A stable baseline plus a repeatable, phase-specific state
// change is strong behavioural evidence; it is not a physical label.
func assessBinaryPhaseEvidence(bitLength int, baseline map[uint64]struct{}, observations []binaryPhaseEvidence) binarySignalAssessment {
	result := binarySignalAssessment{Classification: "unclassified_bit", Reason: "Insufficient phase-specific evidence to establish a repeatable binary state change."}
	if bitLength != 1 {
		result.Classification = "variable_field"
		result.Reason = "This is a multi-bit field; binary-switch classification does not apply."
		return result
	}
	if len(baseline) != 1 {
		result.Classification = "binary_baseline_unstable"
		result.Reason = "The matching ignition-state baseline does not contain exactly one stable bit value."
		return result
	}
	var baselineValue uint64
	for value := range baseline { baselineValue = value }

	bySession := make(map[int64]map[uint64]struct{})
	for _, observation := range observations {
		if observation.SampleCount < minimumSignalSamples || observation.SessionID <= 0 || strings.HasSuffix(observation.PhaseKey, "_baseline") { continue }
		values := valueSet(observation.Counts)
		if len(values) == 0 || len(values) > 2 { continue }
		bySession[observation.SessionID] = values
	}
	result.SupportingSessions = len(bySession)
	if len(bySession) == 0 {
		result.Reason = "No sufficiently sampled completed training phase is available for comparison."
		return result
	}

	var referenceSet map[uint64]struct{}
	for _, values := range bySession {
		if referenceSet == nil { referenceSet = values }
		if sameValueSet(referenceSet, values) { result.ConsistentSessions++ }
		changed := false
		for value := range values { if value != baselineValue { changed = true } }
		if changed { result.ChangedSessions++ }
	}
	if result.ChangedSessions == 0 {
		result.Reason = fmt.Sprintf("The bit remained at baseline value %d in the sufficiently sampled training phases.", baselineValue)
		return result
	}
	result.Classification = "binary_state_change_candidate"
	result.EvidenceScore = 55
	result.Reason = fmt.Sprintf("The matching baseline is stable at %d; the bit takes the opposite state in %d of %d completed training sessions for this exact phase. This is an exercise-associated candidate, not yet a physical-function identification.", baselineValue, result.ChangedSessions, result.SupportingSessions)
	if result.SupportingSessions >= 2 && result.ChangedSessions == result.SupportingSessions && result.ConsistentSessions == result.SupportingSessions {
		result.Classification = "repeatable_binary_behaviour"
		result.EvidenceScore = 85
		result.Reason = fmt.Sprintf("The matching baseline is stable at %d and the same binary state distribution is reproduced in all %d independent completed training sessions for this exact phase. This establishes repeatable binary behaviour, not by itself the physical function.", baselineValue, result.SupportingSessions)
	}
	return result
}

func parseValueCounts(raw map[string]int) map[uint64]int {
	result := make(map[uint64]int, len(raw))
	for value, count := range raw {
		parsed, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err == nil { result[parsed] = count }
	}
	return result
}
