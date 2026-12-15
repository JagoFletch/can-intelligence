package main

import "testing"

func TestAssessPassiveBitrateProbes(t *testing.T) {
	tests := []struct {
		name       string
		probes     []bitrateProbeResult
		wantRate   int
		wantStatus string
	}{
		{
			name: "only 125k has enough valid traffic",
			probes: []bitrateProbeResult{
				{Bitrate: 125000, ValidFrames: 42},
				{Bitrate: 500000, ValidFrames: 0},
			},
			wantRate: 125000,
		},
		{
			name: "only 500k has enough valid traffic",
			probes: []bitrateProbeResult{
				{Bitrate: 125000, ValidFrames: 0},
				{Bitrate: 500000, ValidFrames: 42},
			},
			wantRate: 500000,
		},
		{
			name: "both rates are ambiguous",
			probes: []bitrateProbeResult{
				{Bitrate: 125000, ValidFrames: 42},
				{Bitrate: 500000, ValidFrames: 42},
			},
			wantStatus: "ambiguous",
		},
		{
			name: "few frames do not establish a rate",
			probes: []bitrateProbeResult{
				{Bitrate: 125000, ValidFrames: 4},
				{Bitrate: 500000, ValidFrames: 0},
			},
			wantStatus: "not established",
		},
		{
			name: "probe error is not evidence",
			probes: []bitrateProbeResult{
				{Bitrate: 125000, ValidFrames: 100, Error: "adapter error"},
				{Bitrate: 500000, ValidFrames: 0},
			},
			wantStatus: "not established",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rate, recommendation := assessPassiveBitrateProbes(test.probes, msCANMinimumFrames)
			if rate != test.wantRate {
				t.Fatalf("detected rate = %d, want %d (%s)", rate, test.wantRate, recommendation)
			}
			if test.wantStatus == "ambiguous" && recommendation != "Both rates produced sufficient valid frames. Result is ambiguous; do not enable MS-CAN." {
				t.Fatalf("unexpected ambiguous recommendation: %s", recommendation)
			}
			if test.wantStatus == "not established" && rate != 0 {
				t.Fatalf("weak or failed evidence established rate %d", rate)
			}
		})
	}
}

func TestPassiveBitrateProbeRejectsUnapprovedTargets(t *testing.T) {
	if _, err := runPassiveBitrateProbe(t.Context(), "can0", 125000, msCANProbeDuration); err == nil {
		t.Fatal("HS-CAN must not be altered by the MS-CAN bitrate detector")
	}
	if _, err := runPassiveBitrateProbe(t.Context(), "can1", 250000, msCANProbeDuration); err == nil {
		t.Fatal("unsupported bitrate must be rejected")
	}
	if _, err := runPassiveBitrateProbe(t.Context(), "can1", 125000, 6_000_000_000); err == nil {
		t.Fatal("probe duration above five seconds must be rejected")
	}
}


func TestAssessPassiveBitrateRequiresBothCandidateRates(t *testing.T) {
	probes := []bitrateProbeResult{
		{Bitrate: 125000, ValidFrames: 25},
	}
	if rate, _ := assessPassiveBitrateProbes(probes, msCANMinimumFrames); rate != 0 {
		t.Fatalf("single-rate result established %d bit/s without testing the alternative", rate)
	}
	probes = append(probes, bitrateProbeResult{Bitrate: 125000, ValidFrames: 25})
	if rate, _ := assessPassiveBitrateProbes(probes, msCANMinimumFrames); rate != 0 {
		t.Fatalf("duplicate-rate result established %d bit/s", rate)
	}
}
