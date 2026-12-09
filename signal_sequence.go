package main

import "fmt"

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
	return phase.SampleCount >= minimumSignalSamples &&
		len(values) == 1 && values[value] &&
		phase.FirstValue == value && phase.LastValue == value &&
		phase.TransitionCount == 0 &&
		phase.LeadingRunFraction >= 0.8 && phase.TrailingRunFraction >= 0.8
}

func phaseEndsInBinaryState(phase binaryPhaseEvidence, value uint64) bool {
	values := valueSet(phase.Counts)
	_, observed := values[value]
	return phase.SampleCount >= minimumSignalSamples &&
		observed && phase.LastValue == value &&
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
		if !phaseEndsInBinaryState(action, changedValue) ||
			!stableBinaryPhaseAt(observed, changedValue) ||
			!phaseEndsInBinaryState(returning, baselineValue) ||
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
