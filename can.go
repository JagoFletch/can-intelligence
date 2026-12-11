package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

var canControlMutex sync.Mutex

func canCommand(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "ip", args...)
	output, err := cmd.CombinedOutput()

	return strings.TrimSpace(string(output)), err
}

func canAdapterPresent() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "lsusb")
	output, err := cmd.CombinedOutput()

	if err != nil {
		return false
	}

	return strings.Contains(string(output), "1d50:606f")
}

func canInterfacePresent() bool {
	_, err := os.Stat("/sys/class/net/can0")
	return err == nil
}

func canInterfaceDetails() string {
	output, _ := canCommand("-details", "link", "show", "can0")
	return output
}

func canInterfaceUp() bool {
	output, err := canCommand("-o", "link", "show", "dev", "can0")
	if err != nil {
		return false
	}

	start := strings.Index(output, "<")
	end := strings.Index(output, ">")

	if start == -1 || end == -1 || end <= start {
		return false
	}

	flags := strings.Split(output[start+1:end], ",")
	for _, flag := range flags {
		if flag == "UP" {
			return true
		}
	}

	return false
}

// configuredCANBitrate returns the configured bitrate only when it is one of
// the two supported physical capture rates.
func configuredCANBitrate(details string) (int, bool) {
	fields := strings.Fields(strings.ToLower(details))
	for i, field := range fields {
		if field != "bitrate" || i+1 >= len(fields) {
			continue
		}
		bitrate, err := strconv.Atoi(fields[i+1])
		if err != nil {
			return 0, false
		}
		if bitrate == 125000 || bitrate == 500000 {
			return bitrate, true
		}
		return 0, false
	}
	return 0, false
}

// canDetailsAreSafe verifies the normal HS-CAN bitrate and listen-only mode.
func canDetailsAreSafe(details string) bool {
	return canDetailsAreSafeAtBitrate(details, 125000) || canDetailsAreSafeAtBitrate(details, 500000)
}

// canDetailsAreSafeAtBitrate verifies a specified bitrate and listen-only mode.
func canDetailsAreSafeAtBitrate(details string, expectedBitrate int) bool {
	fields := strings.Fields(strings.ToLower(details))
	bitrateCorrect := false
	listenOnlyEnabled := false

	for i, field := range fields {
		if field == "bitrate" && i+1 < len(fields) {
			bitrateCorrect = fields[i+1] == strconv.Itoa(expectedBitrate)
		}
		if strings.Trim(field, "<>") == "listen-only" {
			listenOnlyEnabled = true
		}
	}

	return bitrateCorrect && listenOnlyEnabled
}

// canInterfaceState reports whether can0 is UP and distinguishes a failed
// status query from an interface that is confirmed DOWN.
func canInterfaceState() (bool, error) {
	output, err := canCommand("-o", "link", "show", "dev", "can0")
	if err != nil {
		return false, fmt.Errorf("cannot determine can0 state: %w (%s)", err, output)
	}

	return parseCANInterfaceState(output)
}

// parseCANInterfaceState parses the UP flag from ip -o link output.
func parseCANInterfaceState(output string) (bool, error) {
	start := strings.Index(output, "<")
	end := strings.Index(output, ">")

	if start == -1 || end == -1 || end <= start {
		return false, fmt.Errorf("unrecognised CAN interface status output")
	}

	for _, flag := range strings.Split(output[start+1:end], ",") {
		if flag == "UP" {
			return true, nil
		}
	}

	return false, nil
}
