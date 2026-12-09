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

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "A capture session is already running"})
		return
	}

	source, err := selectedCaptureSource()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}

	var request sessionStartRequest
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, 1024)
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil && err != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid session start request"})
			return
		}
	}

	if source.networkType == "physical" {
		if err := requireVANMode(); err != nil {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
			return
		}
	}

	if err := prepareManagedCaptureSource(source, request.Bitrate); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	if err := a.capture.start(); err != nil {
		if source.interfaceName == "can0" {
			_, _ = canCommand("link", "set", "can0", "down")
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	status := a.capture.getStatus()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success": true,
		"message": "Capture session started. Physical CAN is operating in verified listen-only mode.",
		"session": status,
	})
}

func (a *App) handleSessionStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	status := a.capture.getStatus()
	if !status.Running {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "No capture session is running"})
		return
	}

	if err := a.capture.stopAndWait(); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	analysisStarted := false
	var analysisRunID int64
	analysisMessage := "Capture saved. Automatic analysis was not started."
	if a.analysis != nil {
		if runID, analysisErr := a.analysis.Start(); analysisErr == nil {
			analysisStarted = true
			analysisRunID = runID
			analysisMessage = "Capture saved. Stored CAN evidence is being analysed automatically."
		} else {
			analysisMessage = "Capture saved. Automatic analysis could not start: " + analysisErr.Error()
		}
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success": true,
		"message": "Capture session stopped and finalised.",
		"session": a.capture.getStatus(),
		"analysis_started": analysisStarted,
		"analysis_run_id": analysisRunID,
		"analysis_message": analysisMessage,
	})
}
