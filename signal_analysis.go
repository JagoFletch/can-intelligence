package main

import "math"

const (
	minimumSignalSamples = 100
	maximumUniqueValues  = 4096
)

type signalSample struct {
	Data []byte
}

type signalCandidate struct {
	StartBit     int     `json:"start_bit"`
	BitLength    int     `json:"bit_length"`
	ByteOrder    string  `json:"byte_order"`
	Samples      int64   `json:"samples"`
	UniqueValues int     `json:"unique_values"`
	Minimum      uint64  `json:"minimum"`
	Maximum      uint64  `json:"maximum"`
	ChangeRate   float64 `json:"change_rate"`
	Confidence   float64 `json:"confidence"`
}

type signalAccumulator struct {
	startBit  int
	bitLength int
	byteOrder string
	samples   int64
	minimum   uint64
	maximum   uint64
	unique    map[uint64]struct{}
	previous  uint64
	hasPrev   bool
	changes   int64
}

func newSignalAccumulator(startBit, bitLength int, byteOrder string) *signalAccumulator {
	return &signalAccumulator{
		startBit:  startBit,
		bitLength: bitLength,
		byteOrder: byteOrder,
		minimum:   math.MaxUint64,
		unique:    make(map[uint64]struct{}),
	}
}

func (a *signalAccumulator) add(value uint64) {
	a.samples++

	if value < a.minimum {
		a.minimum = value
	}
	if value > a.maximum {
		a.maximum = value
	}

	if len(a.unique) < maximumUniqueValues {
		a.unique[value] = struct{}{}
	}

	if a.hasPrev && value != a.previous {
		a.changes++
	}

	a.previous = value
	a.hasPrev = true
}

func (a *signalAccumulator) candidate() (signalCandidate, bool) {
	if a.samples < minimumSignalSamples || len(a.unique) < 2 {
		return signalCandidate{}, false
	}

	changeRate := float64(a.changes) / float64(a.samples-1)
	if changeRate <= 0 {
		return signalCandidate{}, false
	}

	// Confidence reflects the quantity and consistency of evidence.
	// It does not represent confidence in a vehicle-function label.
	sampleScore := math.Min(1, float64(a.samples)/10000)
	variationScore := math.Min(1, changeRate*4)
	uniqueScore := math.Min(1, float64(len(a.unique))/16)

	confidence := 0.45*sampleScore +
		0.35*variationScore +
		0.20*uniqueScore

	return signalCandidate{
		StartBit:     a.startBit,
		BitLength:    a.bitLength,
		ByteOrder:    a.byteOrder,
		Samples:      a.samples,
		UniqueValues: len(a.unique),
		Minimum:      a.minimum,
		Maximum:      a.maximum,
		ChangeRate:   changeRate,
		Confidence:   confidence,
	}, true
}

// analyseSignalSamples examines one CAN message's payload samples.
// It tests every individual payload bit, every byte and adjacent 16-bit fields.
// It does not infer physical units or assign vehicle-function names.
func analyseSignalSamples(samples []signalSample) []signalCandidate {
	if len(samples) == 0 {
		return nil
	}

	dlc := len(samples[0].Data)
	if dlc == 0 || dlc > 8 {
		return nil
	}

	accumulators := make([]*signalAccumulator, 0, dlc+(dlc-1)*2)

	for i := 0; i < dlc; i++ {
		accumulators = append(accumulators,
			newSignalAccumulator(i*8, 8, "unsigned"))
	}

	for i := 0; i < dlc-1; i++ {
		accumulators = append(accumulators,
			newSignalAccumulator(i*8, 16, "little_endian"))
		accumulators = append(accumulators,
			newSignalAccumulator(i*8, 16, "big_endian"))
	}

	for _, sample := range samples {
		if len(sample.Data) != dlc {
			continue
		}

		for i := 0; i < dlc; i++ {
			accumulators[i].add(uint64(sample.Data[i]))
		}

		position := dlc
		for i := 0; i < dlc-1; i++ {
			low := uint64(sample.Data[i])
			high := uint64(sample.Data[i+1])

			accumulators[position].add(low | high<<8)
			position++

			accumulators[position].add(high | low<<8)
			position++
		}
	}

	candidates := analyseBitSamples(samples)
	for _, accumulator := range accumulators {
		if candidate, ok := accumulator.candidate(); ok {
			candidates = append(candidates, candidate)
		}
	}

	return candidates
}
