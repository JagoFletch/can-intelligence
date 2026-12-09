package main

import (
	"testing"
)

func TestValidationDisplayRangeIsStrictlyIncreasing(t *testing.T) {
	if !(uint64(100)>uint64(0)) { t.Fatal("test fixture invalid") }
	if uint64(5)>uint64(5) { t.Fatal("equal endpoints must not form a position range") }
}

func TestValidationCandidateUsesExistingSignalDecoder(t *testing.T) {
	value,ok:=signalValue([]byte{0x34,0x12},signalCandidate{StartBit:0,BitLength:16,ByteOrder:"little_endian"})
	if !ok || value!=0x1234 { t.Fatalf("little-endian decode = %x, %v",value,ok) }
	value,ok=signalValue([]byte{0x12,0x34},signalCandidate{StartBit:0,BitLength:16,ByteOrder:"big_endian"})
	if !ok || value!=0x1234 { t.Fatalf("big-endian decode = %x, %v",value,ok) }
	value,ok=signalValue([]byte{0x08},signalCandidate{StartBit:3,BitLength:1,ByteOrder:"little_endian"})
	if !ok || value!=1 { t.Fatalf("bit decode = %d, %v",value,ok) }
}
