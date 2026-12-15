package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	msCANBitrateCandidateFile = "/var/lib/can-intelligence/mscan-bitrate-candidate"
	msCANBitrateConfirmedFile = "/var/lib/can-intelligence/mscan-bitrate-confirmed"
)

func validCANBitrate(value int) bool {
	return value == 125000 || value == 500000
}

func readBitrateFile(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	value, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || !validCANBitrate(value) {
		return 0
	}
	return value
}

func readConfirmedMSCANBitrate() int {
	return readBitrateFile(msCANBitrateConfirmedFile)
}

func writeBitrateFile(path string, bitrate int) error {
	if !validCANBitrate(bitrate) {
		return fmt.Errorf("unsupported CAN bitrate %d", bitrate)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return fmt.Errorf("cannot prepare CAN configuration directory: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.Itoa(bitrate)+"\n"), 0600); err != nil {
		return fmt.Errorf("cannot write CAN bitrate configuration: %w", err)
	}
	if err := os.Chmod(tmp, 0600); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("cannot secure CAN bitrate configuration: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("cannot commit CAN bitrate configuration: %w", err)
	}
	return nil
}

func saveMSCANBitrateCandidate(bitrate int) error {
	return writeBitrateFile(msCANBitrateCandidateFile, bitrate)
}

func confirmMSCANBitrate(bitrate int) error {
	candidate := readBitrateFile(msCANBitrateCandidateFile)
	if candidate == 0 || candidate != bitrate {
		return fmt.Errorf("bitrate does not match the latest successful passive MS-CAN discovery")
	}
	if err := writeBitrateFile(msCANBitrateConfirmedFile, bitrate); err != nil {
		return err
	}
	_ = os.Remove(msCANBitrateCandidateFile)
	return nil
}
