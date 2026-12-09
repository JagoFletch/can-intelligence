package main

import "testing"

func TestClassifySignalBehaviour(t *testing.T) {
	tests := []struct {
		name string
		bits, baseline, training, sessions, phases int
		repeatedPhase bool
		want string
	}{
		{"repeatable binary", 1, 1, 2, 2, 4, true, "repeatable_binary_behaviour"},
		{"single session binary", 1, 1, 2, 1, 2, false, "binary_behaviour_candidate"},
		{"baseline not stable", 1, 2, 2, 3, 5, true, "unclassified_bit"},
		{"training only one state", 1, 1, 1, 3, 5, true, "unclassified_bit"},
		{"wider variable field", 8, 1, 2, 3, 5, true, "variable_field"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, _ := classifySignalBehaviour(test.bits, test.baseline, test.training, test.sessions, test.phases, test.repeatedPhase)
			if got != test.want {
				t.Fatalf("expected %q, got %q", test.want, got)
			}
		})
	}
}

func TestHasRepeatedPhaseAcrossSessions(t *testing.T) {
	if !hasRepeatedPhaseAcrossSessions(map[string]map[int64]struct{}{
		"brake_observed_repeat_1": {1: {}, 2: {}},
	}) {
		t.Fatal("expected same phase in two sessions to count as repeated")
	}
	if hasRepeatedPhaseAcrossSessions(map[string]map[int64]struct{}{
		"brake_observed_repeat_1": {1: {}},
		"hazards_observed_repeat_1": {2: {}},
	}) {
		t.Fatal("different phases in separate sessions must not count as same-phase repetition")
	}
}
