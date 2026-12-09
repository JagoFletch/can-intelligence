package main

import "testing"

func TestAnalyseBitSamplesFindsIndependentPayloadBits(t *testing.T) {
	samples := make([]signalSample, 400)
	for i := range samples {
		value := byte(0)
		if i%2 == 1 {
			value = 1 << 3
		}
		// Other bits remain constant, proving that the toggling bit is
		// discovered independently rather than as part of the whole byte.
		samples[i] = signalSample{Data: []byte{value, 0xA5}}
	}
	candidates := analyseBitSamples(samples)
	if len(candidates) != 1 {
		t.Fatalf("expected exactly one changing bit, found %d", len(candidates))
	}
	got := candidates[0]
	if got.StartBit != 3 || got.BitLength != 1 || got.ByteOrder != "little_endian" {
		t.Fatalf("unexpected bit location: %+v", got)
	}
	if got.Samples != int64(len(samples)) || got.UniqueValues != 2 || got.Minimum != 0 || got.Maximum != 1 {
		t.Fatalf("unexpected binary statistics: %+v", got)
	}
}

func TestSignalValueExtractsUnalignedBit(t *testing.T) {
	value, ok := signalValue([]byte{0b00101000}, signalCandidate{
		StartBit: 3, BitLength: 1, ByteOrder: "little_endian",
	})
	if !ok || value != 1 {
		t.Fatalf("expected bit 3 to be 1, got value=%d ok=%v", value, ok)
	}
	value, ok = signalValue([]byte{0b00100000}, signalCandidate{
		StartBit: 3, BitLength: 1, ByteOrder: "little_endian",
	})
	if !ok || value != 0 {
		t.Fatalf("expected bit 3 to be 0, got value=%d ok=%v", value, ok)
	}
	if _, ok := signalValue([]byte{0}, signalCandidate{
		StartBit: 8, BitLength: 1, ByteOrder: "little_endian",
	}); ok {
		t.Fatal("expected out-of-range bit to be rejected")
	}
}

func TestAnalyseBitSamplesRejectsConstantBits(t *testing.T) {
	samples := make([]signalSample, 300)
	for i := range samples {
		samples[i] = signalSample{Data: []byte{0xA5}}
	}
	if got := analyseBitSamples(samples); len(got) != 0 {
		t.Fatalf("expected no changing bit candidates, found %d", len(got))
	}
}
