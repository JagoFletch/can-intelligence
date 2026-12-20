package main

import (
	"math"
	"testing"
)

func TestDecodeTransitOdometerResponseDD01(t *testing.T) {
	query := odometerQuery{did: 0xDD01, scale: 1}
	result, stop := decodeTransitOdometerResponse(query, []byte{0x62, 0xDD, 0x01, 0x04, 0x13, 0xA3})
	if stop || result.Status != "reading" || result.KM == nil || *result.KM != 267171 {
		t.Fatalf("unexpected DD01 result: %+v stop=%v", result, stop)
	}
	if result.Miles == nil || *result.Miles < 166000 || *result.Miles > 166100 {
		t.Fatalf("unexpected miles conversion: %+v", result.Miles)
	}
}

func TestDecodeTransitOdometerResponse404CUsesTenthsOfKilometres(t *testing.T) {
	query := odometerQuery{did: 0x404C, scale: 0.1}
	result, stop := decodeTransitOdometerResponse(query, []byte{0x62, 0x40, 0x4C, 0x01, 0xE2, 0x40})
	if stop || result.Status != "reading" || result.KM == nil || math.Abs(*result.KM-12345.6) > 0.0001 {
		t.Fatalf("unexpected 404C result: %+v stop=%v", result, stop)
	}
}

func TestDecodeTransitOdometerResponseRejectsInvalidValues(t *testing.T) {
	query := odometerQuery{did: 0xDD01, scale: 1}
	for _, payload := range [][]byte{
		{0x62, 0xDD, 0x01, 0, 0, 0},
		{0x62, 0xDD, 0x01, 0xFF, 0xFF, 0xFF},
	} {
		result, stop := decodeTransitOdometerResponse(query, payload)
		if stop || result.Status != "invalid_value" {
			t.Fatalf("payload % X should be invalid, got %+v stop=%v", payload, result, stop)
		}
	}
}

func TestDecodeTransitOdometerNegativeResponseStopsFurtherQueries(t *testing.T) {
	query := odometerQuery{did: 0xDD01, scale: 1}
	result, stop := decodeTransitOdometerResponse(query, []byte{0x7F, 0x22, 0x31})
	if !stop || result.Status != "negative_response" || result.NRC != "31" {
		t.Fatalf("negative response was not preserved/stopped: %+v stop=%v", result, stop)
	}
}

func TestDecodeTransitOdometerResponseRejectsWrongDID(t *testing.T) {
	query := odometerQuery{did: 0xDD01, scale: 1}
	result, stop := decodeTransitOdometerResponse(query, []byte{0x62, 0x61, 0x80, 0, 0, 1})
	if stop || result.Status != "unexpected_response" {
		t.Fatalf("wrong DID should be unexpected, got %+v stop=%v", result, stop)
	}
}

func TestDecodePassiveOdometerFrame430KeepsBothCandidateLayouts(t *testing.T) {
	frame := decodePassiveOdometerFrame("123.456", 0x430, []byte{0x83, 0x01, 0x00, 0x59, 0x84, 0x01, 0x13, 0x91})
	if frame.CANID != "0x430" || frame.Byte1To3KM == nil || *frame.Byte1To3KM != 65625 {
		t.Fatalf("unexpected byte 1-3 candidate: %+v", frame)
	}
	if frame.Byte3To5KM == nil || *frame.Byte3To5KM != 0x598401 {
		t.Fatalf("unexpected byte 3-5 candidate: %+v", frame)
	}
}

func TestDecodePassiveOdometerFrame3A0UsesBytes3To5(t *testing.T) {
	frame := decodePassiveOdometerFrame("123.456", 0x3A0, []byte{0x00, 0x00, 0x00, 0x01, 0x02, 0x03, 0x00, 0x00})
	if frame.Byte1To3KM != nil || frame.Byte3To5KM == nil || *frame.Byte3To5KM != 0x010203 {
		t.Fatalf("unexpected 0x3A0 candidate: %+v", frame)
	}
}
