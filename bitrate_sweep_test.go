package main

import (
	"reflect"
	"testing"
)

func TestBitrateSweepRates(t *testing.T) {
	want := []int{
		50000,
		83333,
		100000,
		125000,
		250000,
		500000,
		1000000,
	}

	if !reflect.DeepEqual(bitrateSweepRates, want) {
		t.Fatalf("bitrateSweepRates = %v, want %v", bitrateSweepRates, want)
	}
}

func TestCountSweepFrames(t *testing.T) {
	output := `
(1730000000.123456) can0 123#11223344
(1730000000.123457) can0 18FF50E5#A1B2C3D4
(1730000000.123458) can0 456#R8
(1730000000.123459) vcan0 123#11223344
this is not a CAN frame
(1730000000.123460) can0 123#NOTHEX
`

	got := countSweepFrames(output, "can0")
	const want int64 = 3

	if got != want {
		t.Errorf("countSweepFrames() = %d, want %d", got, want)
	}
}

func TestCountSweepFramesEmptyOutput(t *testing.T) {
	if got := countSweepFrames("", "can0"); got != 0 {
		t.Errorf("countSweepFrames() = %d, want 0", got)
	}
}

func TestCountSweepFramesWrongInterface(t *testing.T) {
	output := `
(1730000000.123456) vcan0 123#11223344
(1730000000.123457) vcan0 456#AABB
`

	if got := countSweepFrames(output, "can0"); got != 0 {
		t.Errorf("countSweepFrames() = %d, want 0", got)
	}
}
