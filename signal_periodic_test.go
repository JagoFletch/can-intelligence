package main

import (
	"testing"
	"time"
)

func TestSignalContextStatsMeasuresRealTransitionIntervals(t *testing.T) {
	start := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	stats := newSignalContextStats()
	for i := 0; i < 7; i++ {
		stats.addTimed(uint64(i%2), start.Add(time.Duration(i)*500*time.Millisecond))
	}
	count, mean, stddev, cv, minimum, maximum, valid := stats.transitionIntervalSummary()
	if !valid {
		t.Fatal("expected valid monotonic timestamps")
	}
	if count != 5 || mean != 0.5 || stddev != 0 || cv != 0 || minimum != 0.5 || maximum != 0.5 {
		t.Fatalf("unexpected interval summary: count=%d mean=%v stddev=%v cv=%v min=%v max=%v", count, mean, stddev, cv, minimum, maximum)
	}
}

func TestSignalContextStatsRejectsNonMonotonicTimestamps(t *testing.T) {
	start := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	stats := newSignalContextStats()
	stats.addTimed(0, start)
	stats.addTimed(1, start.Add(time.Second))
	stats.addTimed(0, start.Add(500*time.Millisecond))
	if _, _, _, _, _, _, valid := stats.transitionIntervalSummary(); valid {
		t.Fatal("non-monotonic timestamps must not produce timing evidence")
	}
}

func periodicObservation(candidate int64, session int64, phase string, cycle float64) signalContextObservation {
	interval := cycle / 2
	return signalContextObservation{
		CandidateID: candidate,
		ContextType: "training",
		Protocol: "hazards",
		TrainingSessionID: session,
		PhaseKey: phase,
		BitLength: 1,
		TimingValid: true,
		TransitionIntervalCount: 8,
		MeanTransitionIntervalSeconds: interval,
		TransitionIntervalCV: 0.03,
		MinimumTransitionIntervalSeconds: interval * 0.97,
		MaximumTransitionIntervalSeconds: interval * 1.03,
	}
}

func TestAssessPeriodicTogglePatternsRequiresBothRepetitions(t *testing.T) {
	items := []signalContextObservation{
		periodicObservation(7, 10, "hazards_observed_repeat_1", 1.0),
	}
	assessPeriodicTogglePatterns(items)
	if items[0].PeriodicClassification != "periodic_toggle_candidate" {
		t.Fatalf("single phase should remain a candidate, got %q", items[0].PeriodicClassification)
	}
	if items[0].PeriodicSupportingSessions != 0 {
		t.Fatalf("incomplete session should not count as supporting: %d", items[0].PeriodicSupportingSessions)
	}
}

func TestAssessPeriodicTogglePatternsFindsIndependentRepeatability(t *testing.T) {
	items := []signalContextObservation{
		periodicObservation(7, 10, "hazards_observed_repeat_1", 1.00),
		periodicObservation(7, 10, "hazards_observed_repeat_2", 1.02),
		periodicObservation(7, 11, "hazards_observed_repeat_1", 1.01),
		periodicObservation(7, 11, "hazards_observed_repeat_2", 0.99),
	}
	assessPeriodicTogglePatterns(items)
	for _, item := range items {
		if item.PeriodicClassification != "repeatable_periodic_toggle" || item.PeriodicSupportingSessions != 2 {
			t.Fatalf("periodicity was not corroborated across sessions: %+v", item)
		}
	}
}
