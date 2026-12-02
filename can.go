package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

var canControlMutex sync.Mutex

type CANConfigRequest struct {
	Bitrate int `json:"bitrate"`
}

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

func (a *App) handleCANStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "GET required",
		})
		return
	}

	details := ""
	mode := "Unavailable"
	modeError := ""
	physicalControlsEnabled := false
	if source, err := selectedCaptureSource(); err == nil {
		if source.networkType == "physical" {
			mode = "VAN"
			physicalControlsEnabled = true
		} else {
			mode = "HOME"
		}
	} else {
		modeError = err.Error()
	}
	if canInterfacePresent() {
		details = canInterfaceDetails()
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"adapter_connected":         canAdapterPresent(),
		"interface_exists":          canInterfacePresent(),
		"interface_details":         details,
		"listen_only":               canDetailsAreSafe(details),
		"interface_up":              canInterfaceUp(),
		"mode":                      mode,
		"mode_error":                modeError,
		"physical_controls_enabled": physicalControlsEnabled,
		"time":                      time.Now().Format(time.RFC3339),
	})
}

func (a *App) handleCANConfigure(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "POST required",
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1024)

	var request CANConfigRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Invalid configuration request",
		})
		return
	}

	// Only the tested 125 kbit/s and expected 500 kbit/s rates are permitted.
	if request.Bitrate != 125000 && request.Bitrate != 500000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Only 125000 or 500000 bit/s is supported",
		})
		return
	}

	if err := requireVANMode(); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if a.capture != nil && a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Stop the capture session before changing CAN interface state",
		})
		return
	}

	if !canAdapterPresent() || !canInterfacePresent() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "CANable adapter or can0 interface not detected",
		})
		return
	}

	if canInterfaceUp() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Stop the CAN interface before changing its configuration",
		})
		return
	}

	if output, err := canCommand("link", "set", "can0", "down"); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "Could not stop CAN interface: " + output,
		})
		return
	}

	output, err := canCommand(
		"link", "set", "can0", "type", "can",
		"bitrate", strconv.Itoa(request.Bitrate),
		"listen-only", "on",
	)

	if err != nil {
		_, _ = canCommand("link", "set", "can0", "down")

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "CAN configuration failed: " + output,
		})
		return
	}

	details := canInterfaceDetails()

	if !canDetailsAreSafe(details) {
		_, _ = canCommand("link", "set", "can0", "down")

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "Listen-only mode could not be verified. Interface left down.",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success":     true,
		"message":     "Configured in listen-only mode. Interface remains stopped.",
		"bitrate":     request.Bitrate,
		"listen_only": true,
		"details":     details,
	})
}

func (a *App) handleCANStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "POST required",
		})
		return
	}

	if err := requireVANMode(); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if a.capture != nil && a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Stop the capture session before changing CAN interface state",
		})
		return
	}

	if !canAdapterPresent() || !canInterfacePresent() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "CANable adapter or can0 interface not detected",
		})
		return
	}

	details := canInterfaceDetails()

	if !canDetailsAreSafe(details) {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Listen-only mode is not configured. Configure the interface first.",
		})
		return
	}

	output, err := canCommand("link", "set", "can0", "up")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "Could not start CAN interface: " + output,
		})
		return
	}

	details = canInterfaceDetails()

	if !canDetailsAreSafe(details) {
		_, _ = canCommand("link", "set", "can0", "down")

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "Listen-only mode verification failed. Interface stopped.",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success":     true,
		"message":     "CAN interface started in listen-only mode.",
		"listen_only": true,
		"details":     details,
	})
}

func (a *App) handleCANStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "POST required",
		})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if a.capture != nil && a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Stop the capture session before stopping the CAN interface",
		})
		return
	}

	if !canInterfacePresent() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "can0 interface not detected",
		})
		return
	}

	output, err := canCommand("link", "set", "can0", "down")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "Could not stop CAN interface: " + output,
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success": true,
		"message": "CAN interface stopped.",
	})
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
