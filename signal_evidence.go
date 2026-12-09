package main

import (
	"fmt"
	"math"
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
	TransitionCount int64
	FirstValue uint64
	LastValue uint64
	LeadingRunFraction float64
	TrailingRunFraction float64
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

	bySession := make(map[int64]binaryPhaseEvidence)
	for _, observation := range observations {
		if observation.SampleCount < minimumSignalSamples || observation.SessionID <= 0 || strings.HasSuffix(observation.PhaseKey, "_baseline") { continue }
		values := valueSet(observation.Counts)
		if len(values) == 0 || len(values) > 2 { continue }
		bySession[observation.SessionID] = observation
	}
	result.SupportingSessions = len(bySession)
	if len(bySession) == 0 {
		result.Reason = "No sufficiently sampled completed training phase is available for comparison."
		return result
	}

	var referenceValues map[uint64]struct{}
	var referenceFirst, referenceLast uint64
	var referenceTransitionState bool
	var referenceLeading, referenceTrailing float64
	signatureSet := false
	stableEndSessions := 0
	for _, observation := range bySession {
		values := valueSet(observation.Counts)
		if referenceValues == nil { referenceValues = values }
		consistent := sameValueSet(referenceValues, values)
		transitionState := observation.TransitionCount > 0
		if !signatureSet {
			referenceFirst, referenceLast = observation.FirstValue, observation.LastValue
			referenceTransitionState = transitionState
			referenceLeading, referenceTrailing = observation.LeadingRunFraction, observation.TrailingRunFraction
			signatureSet = true
		} else if consistent {
			consistent = observation.FirstValue == referenceFirst &&
				observation.LastValue == referenceLast &&
				transitionState == referenceTransitionState &&
				math.Abs(observation.LeadingRunFraction-referenceLeading) <= 0.25 &&
				math.Abs(observation.TrailingRunFraction-referenceTrailing) <= 0.25
		}
		if consistent { result.ConsistentSessions++ }
		changed := false
		for value := range values { if value != baselineValue { changed = true } }
		if changed { result.ChangedSessions++ }
		if observation.LastValue != baselineValue && observation.TrailingRunFraction >= 0.8 {
			stableEndSessions++
		}
	}
	if result.ChangedSessions == 0 {
		result.Reason = fmt.Sprintf("The bit remained at baseline value %d in the sufficiently sampled training phases.", baselineValue)
		return result
	}
	result.Classification = "binary_state_change_candidate"
	result.EvidenceScore = 55
	result.Reason = fmt.Sprintf("The matching baseline is stable at %d; the bit takes the opposite state in %d of %d completed sessions. Ordered frame evidence shows %d consistent phase signatures and a stable changed ending in %d sessions.", baselineValue, result.ChangedSessions, result.SupportingSessions, result.ConsistentSessions, stableEndSessions)
	if result.SupportingSessions >= 2 && result.ChangedSessions == result.SupportingSessions &&
		result.ConsistentSessions == result.SupportingSessions && stableEndSessions == result.SupportingSessions {
		result.Classification = "repeatable_binary_behaviour"
		result.EvidenceScore = 90
		result.Reason = fmt.Sprintf("The baseline is stable at %d. All %d independent sessions reproduce the same binary state distribution and ordered transition signature, ending in the opposite state with at least 80%% of the phase's final samples stable. This establishes repeatable binary behaviour, not by itself the physical function.", baselineValue, result.SupportingSessions)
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
