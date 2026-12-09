package main

import (
	"encoding/json"
	"fmt"
	"math"
)

const minimumMomentaryPulseSamples = 20

type momentaryPulseKey struct {
	CandidateID int64
	Protocol string
}

type momentaryPulseSessionKey struct {
	momentaryPulseKey
	SessionID int64
}

type momentaryPulseAssessment struct {
	Classification string
	Reason string
	SupportingSessions int
	ConfirmedSessions int
	PulseDurationSeconds float64
}

func stableSignalAt(item signalContextObservation, value uint64) bool {
	var counts map[string]int
	if json.Unmarshal(item.ValueCounts, &counts) != nil { return false }
	values := parseValueCounts(counts)
	return item.SampleCount >= minimumMomentaryPulseSamples &&
		len(values) == 1 && values[value] > 0 &&
		item.FirstValue == value && item.LastValue == value &&
		item.TransitionCount == 0 &&
		item.LeadingRunFraction >= 0.8 && item.TrailingRunFraction >= 0.8
}

func momentaryPulseDuration(item signalContextObservation, baseline uint64) (float64, bool) {
	var counts map[string]int
	if json.Unmarshal(item.ValueCounts, &counts) != nil { return 0, false }
	values := parseValueCounts(counts)
	_, baselineSeen := values[baseline]
	_, pulseSeen := values[1-baseline]
	if item.SampleCount < minimumMomentaryPulseSamples || len(values) != 2 ||
		!baselineSeen || !pulseSeen ||
		item.FirstValue != baseline || item.LastValue != baseline ||
		item.TransitionCount != 2 || !item.TimingValid ||
		item.TransitionIntervalCount != 1 {
		return 0, false
	}
	duration := item.MeanTransitionIntervalSeconds
	if duration < 0.02 || duration > 2.5 { return 0, false }
	return duration, true
}

// assessMomentaryPulsePatterns looks for a brief binary excursion during each
// deliberate press phase, followed by a stable return to baseline. It does
// not infer the physical identity of the control or the ECU that emitted it.
func assessMomentaryPulsePatterns(observations []signalContextObservation) map[momentaryPulseKey]momentaryPulseAssessment {
	bySession := make(map[momentaryPulseSessionKey]map[string]signalContextObservation)
	for _, item := range observations {
		if item.ContextType != "training" || item.BitLength != 1 ||
			item.TrainingSessionID <= 0 || item.Protocol == "" {
			continue
		}
		key := momentaryPulseSessionKey{
			momentaryPulseKey: momentaryPulseKey{CandidateID:item.CandidateID, Protocol:item.Protocol},
			SessionID:item.TrainingSessionID,
		}
		if bySession[key] == nil { bySession[key] = make(map[string]signalContextObservation) }
		bySession[key][item.PhaseKey] = item
	}

	type sessionResult struct { duration float64; complete bool; reason string }
	perSession := make(map[momentaryPulseSessionKey]sessionResult)
	for key, phases := range bySession {
		baseline, baselineOK := phases[key.Protocol+"_baseline"]
		press1, press1OK := phases[key.Protocol+"_press_1"]
		observed1, observed1OK := phases[key.Protocol+"_observed_1"]
		press2, press2OK := phases[key.Protocol+"_press_2"]
		observed2, observed2OK := phases[key.Protocol+"_observed_2"]
		if !baselineOK || !press1OK || !observed1OK || !press2OK || !observed2OK {
			continue
		}
		var baselineValues map[string]int
		if json.Unmarshal(baseline.ValueCounts, &baselineValues) != nil { continue }
		values := parseValueCounts(baselineValues)
		if baseline.SampleCount < minimumMomentaryPulseSamples || len(values) != 1 {
			perSession[key] = sessionResult{reason:"The released-control baseline was not a stable single-bit state."}
			continue
		}
		var baselineValue uint64
		for value := range values { baselineValue = value }
		if !stableSignalAt(baseline, baselineValue) ||
			!stableSignalAt(observed1, baselineValue) ||
			!stableSignalAt(observed2, baselineValue) {
			perSession[key] = sessionResult{reason:"The signal did not return to a stable baseline after both press events."}
			continue
		}
		duration1, ok1 := momentaryPulseDuration(press1, baselineValue)
		duration2, ok2 := momentaryPulseDuration(press2, baselineValue)
		if !ok1 || !ok2 {
			perSession[key] = sessionResult{reason:"Both press phases did not contain one brief, timed excursion away from baseline and back."}
			continue
		}
		mean := (duration1 + duration2) / 2
		if math.Abs(duration1-duration2)/mean > 0.30 {
			perSession[key] = sessionResult{reason:"The two press events did not reproduce a similar pulse duration."}
			continue
		}
		perSession[key] = sessionResult{duration:mean, complete:true}
	}

	type aggregate struct { durations []float64 }
	aggregates := make(map[momentaryPulseKey]*aggregate)
	for sessionKey, result := range perSession {
		if !result.complete { continue }
		key := sessionKey.momentaryPulseKey
		if aggregates[key] == nil { aggregates[key] = &aggregate{} }
		aggregates[key].durations = append(aggregates[key].durations, result.duration)
	}

	result := make(map[momentaryPulseKey]momentaryPulseAssessment)
	for key, aggregate := range aggregates {
		assessment := momentaryPulseAssessment{
			Classification:"momentary_pulse_candidate",
			Reason:"Both press repetitions produced a brief binary pulse followed by a stable return to baseline in one completed session. This is behavioural evidence, not physical-function identification.",
			SupportingSessions:len(aggregate.durations),
			PulseDurationSeconds:aggregate.durations[0],
		}
		if len(aggregate.durations) >= 2 {
			var total float64
			for _, duration := range aggregate.durations { total += duration }
			mean := total / float64(len(aggregate.durations))
			consistent := true
			for _, duration := range aggregate.durations {
				if math.Abs(duration-mean)/mean > 0.25 { consistent = false; break }
			}
			if consistent {
				assessment.Classification = "repeatable_momentary_pulse"
				assessment.Reason = fmt.Sprintf("Both press repetitions produced a brief pulse and stable return, reproduced in %d independent completed sessions with similar pulse duration. This is strong behavioural evidence, not physical-function identification.", len(aggregate.durations))
				assessment.ConfirmedSessions = len(aggregate.durations)
				assessment.PulseDurationSeconds = mean
			} else {
				assessment.Classification = "inconsistent_momentary_pulse"
				assessment.Reason = "A brief pulse was reproduced in multiple sessions, but its duration was not consistent enough for a repeatable classification."
			}
		}
		result[key] = assessment
	}
	return result
}
