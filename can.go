package main

import (
	"context"
	"encoding/json"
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
	if canInterfacePresent() {
		details = canInterfaceDetails()
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"adapter_connected": canAdapterPresent(),
		"interface_exists":  canInterfacePresent(),
		"interface_details": details,
		"listen_only":       strings.Contains(strings.ToLower(details), "listen-only"),
		"interface_up":      canInterfaceUp(),
		"time":              time.Now().Format(time.RFC3339),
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

	// Only the confirmed HS-CAN bitrate is permitted.
	if request.Bitrate != 500000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Only 500000 bit/s is currently supported",
		})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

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

	if !strings.Contains(strings.ToLower(details), "listen-only") {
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

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if !canAdapterPresent() || !canInterfacePresent() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "CANable adapter or can0 interface not detected",
		})
		return
	}

	details := canInterfaceDetails()

	if !strings.Contains(strings.ToLower(details), "listen-only") {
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

	if !strings.Contains(strings.ToLower(details), "listen-only") {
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
