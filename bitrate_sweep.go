package main

import (
	"strings"
)

// bitrateSweepRates is the fixed sequence used by the diagnostic sweep.
// The interface must be DOWN before changing between these rates.
var bitrateSweepRates = []int{
	50000,
	83333,
	100000,
	125000,
	250000,
	500000,
	1000000,
}

// countSweepFrames counts only lines accepted by the existing CAN parser.
// Invalid lines are ignored and no frames are stored in the normal database.
func countSweepFrames(output string, expectedInterface string) int64 {
	var count int64

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if _, err := parseCandumpLine(line, expectedInterface); err == nil {
			count++
		}
	}

	return count
}
