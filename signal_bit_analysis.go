package main

// Bit-level discovery treats every payload bit as an independent candidate.
// CAN payload bit numbering is LSB-first within each byte (DBC Intel numbering).
// This deliberately describes observed behaviour only; it does not assign a
// physical vehicle-function label.
func analyseBitSamples(samples []signalSample) []signalCandidate {
	if len(samples) == 0 {
		return nil
	}
	dlc := len(samples[0].Data)
	if dlc < 1 || dlc > 8 {
		return nil
	}
	accumulators := make([]*signalAccumulator, dlc*8)
	for bit := range accumulators {
		accumulators[bit] = newSignalAccumulator(bit, 1, "little_endian")
	}
	for _, sample := range samples {
		if len(sample.Data) != dlc {
			continue
		}
		for bit := 0; bit < dlc*8; bit++ {
			value := (sample.Data[bit/8] >> uint(bit%8)) & 1
			accumulators[bit].add(uint64(value))
		}
	}
	result := make([]signalCandidate, 0, len(accumulators))
	for _, accumulator := range accumulators {
		if candidate, ok := accumulator.candidate(); ok {
			result = append(result, candidate)
		}
	}
	return result
}
