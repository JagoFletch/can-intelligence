package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestSignalValueExtractsSupportedFieldOrders(t *testing.T) {
	cases := []struct {
		name string
		candidate signalCandidate
		data []byte
		want uint64
	}{
		{"byte", signalCandidate{StartBit: 8, BitLength: 8, ByteOrder: "unsigned"}, []byte{0x11, 0x22}, 0x22},
		{"little endian", signalCandidate{StartBit: 0, BitLength: 16, ByteOrder: "little_endian"}, []byte{0x34, 0x12}, 0x1234},
		{"big endian", signalCandidate{StartBit: 0, BitLength: 16, ByteOrder: "big_endian"}, []byte{0x12, 0x34}, 0x1234},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got, ok := signalValue(test.data, test.candidate)
			if !ok || got != test.want { t.Fatalf("got %x, %v; want %x, true", got, ok, test.want) }
		})
	}
}

func TestSignalValueRejectsUnsupportedField(t *testing.T) {
	if _, ok := signalValue([]byte{1}, signalCandidate{StartBit: 0, BitLength: 16, ByteOrder: "little_endian"}); ok {
		t.Fatal("expected truncated 16-bit field to be rejected")
	}
	if _, ok := signalValue([]byte{1, 2}, signalCandidate{StartBit: 1, BitLength: 8, ByteOrder: "unsigned"}); ok {
		t.Fatal("expected non-byte-aligned field to be rejected")
	}
}

func TestSignalContextStatsRetainsDistributionAndChangeRate(t *testing.T) {
	stats := newSignalContextStats()
	stats.add(1)
	stats.add(1)
	stats.add(2)
	stats.add(2)
	if stats.samples != 4 || stats.minimum != 1 || stats.maximum != 2 || len(stats.counts) != 2 ||
		stats.firstValue != 1 || stats.lastValue != 2 || stats.changes != 1 ||
		stats.leadingRunFraction() != 0.5 || stats.trailingRunFraction() != 0.5 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.changeRate() != 1.0/3.0 {
		t.Fatalf("change rate = %v, want %v", stats.changeRate(), 1.0/3.0)
	}
}

func TestBaselineStateForPhaseKeyIsConservative(t *testing.T) {
	for key, want := range map[string]string{
		"baseline_position_0_initial": "position_0",
		"baseline_position_0_returned": "position_0",
		"baseline_position_1_settled": "position_1",
		"baseline_position_1_settled_return": "position_1",
		"baseline_position_2_settled": "position_2",
		"baseline_position_1_transition": "transition",
	} {
		got, ok := baselineStateForPhaseKey(key)
		if !ok || got != want { t.Errorf("%s => %q,%v; want %q,true", key, got, ok, want) }
	}
	if _, ok := baselineStateForPhaseKey("baseline_to_position_2"); ok {
		t.Fatal("action phase must not be treated as a settled reference state")
	}
}

func TestRawJSONFromSQLiteText(t *testing.T) {
	stored := `{"1":12,"2":3}`
	raw := rawJSONFromSQLiteText(stored)
	var counts map[string]int
	if err := json.Unmarshal(raw, &counts); err != nil {
		t.Fatalf("stored SQLite JSON could not be decoded: %v", err)
	}
	if counts["1"] != 12 || counts["2"] != 3 {
		t.Fatalf("unexpected decoded counts: %#v", counts)
	}
}

func TestSignalContextStatsTracksOrderedTransitionsAndStableEdges(t *testing.T) {
	stats := newSignalContextStats()
	for _, value := range []uint64{0, 0, 1, 1, 1} { stats.add(value) }
	if stats.firstValue != 0 || stats.lastValue != 1 || stats.changes != 1 {
		t.Fatalf("unexpected ordered signal measurements: %+v", stats)
	}
	if stats.leadingRunFraction() != 0.4 || stats.trailingRunFraction() != 0.6 {
		t.Fatalf("unexpected stable edge fractions: leading=%v trailing=%v", stats.leadingRunFraction(), stats.trailingRunFraction())
	}
}


func TestSignalContextStatsStoresTimestampedTransitions(t *testing.T) {
	stats:=newSignalContextStats()
	base:=time.Date(2026,12,9,10,0,0,0,time.UTC)
	for index,value:=range []uint64{0,0,1,1,0} {
		stats.addTimed(value,base.Add(time.Duration(index)*100*time.Millisecond))
	}
	if len(stats.transitionEvents)!=2 || stats.transitionEventsTruncated {
		t.Fatalf("unexpected transition history: %+v truncated=%v",stats.transitionEvents,stats.transitionEventsTruncated)
	}
	if stats.transitionEvents[0].From!=0 || stats.transitionEvents[0].To!=1 ||
		stats.transitionEvents[1].From!=1 || stats.transitionEvents[1].To!=0 {
		t.Fatalf("unexpected transition sequence: %+v",stats.transitionEvents)
	}
	if !stats.timingValid {t.Fatal("monotonic timestamps should remain valid")}
}

func TestSignalContextStatsInvalidatesTransitionHistoryOnBadTimestamps(t *testing.T) {
	stats:=newSignalContextStats()
	base:=time.Date(2026,12,9,10,0,0,0,time.UTC)
	stats.addTimed(0,base)
	stats.addTimed(1,base.Add(time.Second))
	stats.addTimed(0,base)
	if stats.timingValid || !stats.transitionEventsTruncated || len(stats.transitionEvents)!=0 {
		t.Fatalf("invalid timestamp sequence should discard timing history: %+v",stats)
	}
}
