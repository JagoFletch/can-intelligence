package main

import (
	"database/sql"
	"fmt"
	"net/http"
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
