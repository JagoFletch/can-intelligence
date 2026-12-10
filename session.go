package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

type sessionStartRequest struct {
	Bitrate int `json:"bitrate"`
}

const interruptedCaptureMarker = "[interrupted by application restart]"

// recoverInterruptedCaptures closes database records left open by an earlier
// application process. A newly started process cannot still own those sessions.
func recoverInterruptedCaptures(db *sql.DB) error {
	_, err := db.Exec(
		`UPDATE captures
		 SET ended_at = ?,
		     description = CASE
		       WHEN COALESCE(description, '') = '' THEN ?
		       WHEN instr(description, ?) > 0 THEN description
		       ELSE description || ' ' || ?
		     END
		 WHERE ended_at IS NULL`,
		time.Now().UTC().Format(time.RFC3339Nano),
		interruptedCaptureMarker,
		interruptedCaptureMarker,
		interruptedCaptureMarker,
	)
	if err != nil {
		return fmt.Errorf("cannot mark interrupted capture sessions: %w", err)
	}
	return nil
}

func prepareManagedCaptureSource(source captureSource, requestedBitrate int) error {
	if source.networkType == "virtual" {
		if source.interfaceName != "vcan0" || !interfaceIsUp("vcan0") {
			return fmt.Errorf("virtual CAN interface vcan0 is not available and UP")
		}
		return nil
	}

	if source.networkType != "physical" || source.interfaceName != "can0" {
		return fmt.Errorf("selected capture source is not an approved interface")
	}
	if requestedBitrate != 125000 && requestedBitrate != 500000 {
		return fmt.Errorf("select either 125000 or 500000 bit/s")
	}
	if !canAdapterPresent() || !canInterfacePresent() {
		return fmt.Errorf("CANable adapter or can0 interface not detected")
	}

	if canInterfaceUp() {
		details := canInterfaceDetails()
		bitrate, supported := configuredCANBitrate(details)
		if !supported || bitrate != requestedBitrate ||
			!canDetailsAreSafeAtBitrate(details, requestedBitrate) {
			return fmt.Errorf("can0 is already UP with a different or unverified configuration; stop it in Hardware before starting a session")
		}
		return nil
	}

	if output, err := canCommand("link", "set", "can0", "down"); err != nil {
		return fmt.Errorf("could not ensure can0 is stopped before configuration: %s", output)
	}

	output, err := canCommand(
		"link", "set", "can0", "type", "can",
		"bitrate", strconv.Itoa(requestedBitrate),
		"listen-only", "on",
	)
	if err != nil {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("could not configure can0 in listen-only mode: %s", output)
	}

	details := canInterfaceDetails()
	if !canDetailsAreSafeAtBitrate(details, requestedBitrate) {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("listen-only mode and requested bitrate could not be verified; can0 has been left DOWN")
	}

	output, err = canCommand("link", "set", "can0", "up")
	if err != nil {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("could not bring can0 UP: %s", output)
	}

	details = canInterfaceDetails()
	if !canDetailsAreSafeAtBitrate(details, requestedBitrate) {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("listen-only verification failed after starting; can0 has been stopped")
	}

	return nil
}

func (a *App) handleSessionStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.capture == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Automatic receiver is unavailable"})
		return
	}
	status := a.capture.getStatus()
	if !status.Running {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "The automatic receiver is not ready: " + status.Error})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success": true,
		"message": "The continuous receive pipeline is already running. No separate capture session needs to be started.",
		"session": status,
	})
}

func (a *App) handleSessionStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	writeJSON(w, http.StatusConflict, map[string]string{
		"error": "The CAN receiver runs continuously and cannot be stopped from the Live Monitor. Only Signal Activity has a routine start/stop control.",
	})
}
