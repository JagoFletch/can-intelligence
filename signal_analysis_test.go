package main

import (
	"testing"
)

func TestAnalyseSignalSamplesFindsChangingByte(t *testing.T) {
	samples := make([]signalSample, 500)

	for i := range samples {
		samples[i] = signalSample{
			Data: []byte{
				byte(i % 256),
				0xAA,
				0x55,
				0x00,
			},
		}
	}

	candidates := analyseSignalSamples(samples)

	found := false
	for _, candidate := range candidates {
		if candidate.StartBit == 0 &&
			candidate.BitLength == 8 &&
			candidate.ByteOrder == "unsigned" {
			found = true

			if candidate.Samples != 500 {
				t.Fatalf("expected 500 samples, got %d", candidate.Samples)
			}
			if candidate.UniqueValues != 256 {
				t.Fatalf("expected 256 unique values, got %d", candidate.UniqueValues)
			}
			if candidate.Minimum != 0 || candidate.Maximum != 255 {
				t.Fatalf("unexpected range: %d to %d",
					candidate.Minimum, candidate.Maximum)
			}
			if candidate.Confidence <= 0 {
				t.Fatal("expected positive evidence confidence")
			}
		}
	}

	if !found {
		t.Fatal("changing byte candidate was not found")
	}
}

func TestAnalyseSignalSamplesFindsBothByteOrders(t *testing.T) {
	samples := make([]signalSample, 300)

	for i := range samples {
		value := uint16(i)
		samples[i] = signalSample{
			Data: []byte{
				byte(value),
				byte(value >> 8),
			},
		}
	}

	candidates := analyseSignalSamples(samples)

	foundLittle := false
	foundBig := false

	for _, candidate := range candidates {
		if candidate.StartBit != 0 || candidate.BitLength != 16 {
			continue
		}

		if candidate.ByteOrder == "little_endian" {
			foundLittle = true
		}
		if candidate.ByteOrder == "big_endian" {
			foundBig = true
		}
	}

	if !foundLittle || !foundBig {
		t.Fatalf("expected both byte orders, got little=%v big=%v",
			foundLittle, foundBig)
	}
}

func TestAnalyseSignalSamplesRejectsConstantFields(t *testing.T) {
	samples := make([]signalSample, 500)

	for i := range samples {
		samples[i] = signalSample{
			Data: []byte{0xAA, 0xBB, 0xCC, 0xDD},
		}
	}

	if candidates := analyseSignalSamples(samples); len(candidates) != 0 {
		t.Fatalf("expected no candidates for constant payloads, got %d",
			len(candidates))
	}
}

func TestAnalyseSignalSamplesRequiresMinimumEvidence(t *testing.T) {
	samples := make([]signalSample, minimumSignalSamples-1)

	for i := range samples {
		samples[i] = signalSample{
			Data: []byte{byte(i), 0xAA},
		}
	}

	if candidates := analyseSignalSamples(samples); len(candidates) != 0 {
		t.Fatalf("expected no candidates below sample threshold, got %d",
			len(candidates))
	}
}

func TestAnalyseSignalSamplesIgnoresInconsistentPayloadLengths(t *testing.T) {
	samples := make([]signalSample, 200)

	for i := range samples {
		samples[i] = signalSample{Data: []byte{byte(i), 0xAA}}
	}

	samples = append(samples, signalSample{Data: []byte{1, 2, 3}})

	candidates := analyseSignalSamples(samples)

	for _, candidate := range candidates {
		if candidate.Samples != 200 {
			t.Fatalf("unexpected sample count: %d", candidate.Samples)
		}
	}
}

func TestAnalyseSignalSamplesRejectsInvalidDLC(t *testing.T) {
	for _, data := range [][]byte{
		{},
		make([]byte, 9),
	} {
		if candidates := analyseSignalSamples([]signalSample{{Data: data}}); len(candidates) != 0 {
			t.Fatalf("expected no candidates for DLC %d", len(data))
		}
	}
}
