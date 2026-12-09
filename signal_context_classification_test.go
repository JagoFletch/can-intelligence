package main

import "testing"

func TestClassifySignalBehaviour(t *testing.T) {
	tests := []struct {
		name string
		bits, baseline, training, sessions, phases int
		want string
	}{
		{"repeatable binary", 1, 1, 2, 2, 4, "repeatable_binary_behaviour"},
		{"single session binary", 1, 1, 2, 1, 2, "binary_behaviour_candidate"},
		{"baseline not stable", 1, 2, 2, 3, 5, "unclassified_bit"},
		{"training only one state", 1, 1, 1, 3, 5, "unclassified_bit"},
		{"wider variable field", 8, 1, 2, 3, 5, "variable_field"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, _ := classifySignalBehaviour(test.bits, test.baseline, test.training, test.sessions, test.phases)
			if got != test.want {
				t.Fatalf("expected %q, got %q", test.want, got)
			}
		})
	}
}
