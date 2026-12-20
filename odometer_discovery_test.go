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
