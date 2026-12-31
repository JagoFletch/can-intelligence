package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type activitySession struct {
	ID             int64  `json:"id"`
	NetworkID      int64  `json:"network_id"`
	Interface      string `json:"interface"`
	CaptureIDStart int64  `json:"capture_id_started"`
	StartedAt      string `json:"started_at"`
	EndedAt        string `json:"ended_at,omitempty"`
	StartFrameID   int64  `json:"start_frame_id"`
	ActivityStartFrameID int64 `json:"activity_start_frame_id"`
	EndFrameID     *int64 `json:"end_frame_id,omitempty"`
	Status         string `json:"status"`
	AnalysisMode string `json:"analysis_mode"`
}

// recoverInterruptedActivitySessions closes any window left active by an
// application restart. It preserves the raw frame range already captured.
func recoverInterruptedActivitySessions(db *sql.DB) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := db.Exec(`
		UPDATE activity_sessions
		SET status = 'interrupted',
		    ended_at = ?,
		    end_frame_id = (SELECT COALESCE(MAX(id), 0) FROM can_frames)
		WHERE status = 'active'
	`, now)
	return err
}

func (a *App) handleActivitySessions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`
			SELECT id, network_id, interface, capture_id_started, started_at,
			       ended_at, start_frame_id, activity_start_frame_id, end_frame_id, status, analysis_mode
			FROM activity_sessions
			ORDER BY id DESC
			LIMIT 25
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read activity sessions: " + err.Error()})
			return
		}
		defer rows.Close()
		items := make([]activitySession, 0)
		for rows.Next() {
			var item activitySession
			var endedAt sql.NullString
			var endFrameID sql.NullInt64
			if err := rows.Scan(&item.ID, &item.NetworkID, &item.Interface,
				&item.CaptureIDStart, &item.StartedAt, &endedAt,
				&item.StartFrameID, &item.ActivityStartFrameID, &endFrameID, &item.Status, &item.AnalysisMode); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read activity session: " + err.Error()})
				return
			}
			if endedAt.Valid {
				item.EndedAt = endedAt.String
			}
			if endFrameID.Valid {
				value := endFrameID.Int64
				item.EndFrameID = &value
			}
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading activity sessions: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sessions": items, "count": len(items)})

	case http.MethodPost:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Use /start or /end"})
	default:
		w.Header().Set("Allow", "GET")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
	}
}

func (a *App) handleActivitySessionStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.capture == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Continuous CAN receiver is not available"})
		return
	}
	a.capture.activityMu.Lock()
	defer a.capture.activityMu.Unlock()
 if otaInstalling(){writeJSON(w,409,map[string]string{"error":"CAN capture is paused for software installation"});return}
	var request struct {
		AnalysisMode string `json:"analysis_mode"`
		Interface    string `json:"interface"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil && err != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid session request"})
			return
		}
	}
	mode := strings.ToLower(strings.TrimSpace(request.AnalysisMode))
	if mode == "" {
		if err := a.db.QueryRow("SELECT value FROM app_preferences WHERE preference_key='default_activity_mode'").Scan(&mode); err != nil && err != sql.ErrNoRows { writeJSON(w,500,map[string]string{"error":"Cannot read default activity mode: "+err.Error()}); return }
	}
	if mode == "" { mode = activityModeControl }
	if mode != activityModeControl && mode != activityModeGrid { writeJSON(w,400,map[string]string{"error":"analysis_mode must be control or grid"}); return }
	_, _ = a.db.Exec("INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode',?,?) ON CONFLICT(preference_key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",mode,time.Now().UTC().Format(time.RFC3339Nano))
	interfaceName := strings.TrimSpace(request.Interface)
	if interfaceName == "" {
		// Backwards-compatible default: choose the first active receiver in
		// deterministic bus order. The UI sends an explicit interface whenever
		// the user has selected a network.
		for _, candidate := range []string{"can0", "can1", "vcan0"} {
			if a.capture.getStatusForInterface(candidate).Running {
				interfaceName = candidate
				break
			}
		}
		if interfaceName == "" {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "No automatic CAN receiver is currently running"})
			return
		}
	}
	if interfaceName != "can0" && interfaceName != "can1" && interfaceName != "vcan0" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Unsupported CAN interface"})
		return
	}
	captureStatus := a.capture.getStatusForInterface(interfaceName)
	if !captureStatus.Running || captureStatus.CaptureID <= 0 {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Wait for the automatic CAN receiver to be running before starting an activity session"})
		return
	}

	var networkID int64
	if err := a.db.QueryRow(`SELECT network_id FROM captures WHERE id = ?`, captureStatus.CaptureID).Scan(&networkID); err != nil || networkID <= 0 {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The active capture is not linked to a known CAN network"})
		return
	}

	tx, err := a.db.Begin()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot begin activity session: " + err.Error()})
		return
	}
	defer tx.Rollback()

	var activeCount int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM activity_sessions WHERE status = 'active' AND network_id = ?`, networkID).Scan(&activeCount); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot check active activity session: " + err.Error()})
		return
	}
	if activeCount > 0 {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "An activity session is already active on this CAN network; end it before starting another"})
		return
	}

	var startFrameID int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(id), 0) + 1 FROM can_frames`).Scan(&startFrameID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish activity frame boundary: " + err.Error()})
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := tx.Exec(`
		INSERT INTO activity_sessions
			(network_id, interface, capture_id_started, started_at, start_frame_id, activity_start_frame_id, status, analysis_mode)
		VALUES (?, ?, ?, ?, ?, ?, 'active', ?)
	`, networkID, captureStatus.Interface, captureStatus.CaptureID, now, startFrameID, startFrameID, mode)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Cannot start activity session: " + err.Error()})
		return
	}
	id, err := result.LastInsertId()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read new activity session ID: " + err.Error()})
		return
	}
	if err := tx.Commit(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot commit activity session: " + err.Error()})
		return
	}
	a.capture.setRecording(interfaceName, true)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "session": activitySession{
			ID: id, NetworkID: networkID, Interface: captureStatus.Interface,
			CaptureIDStart: captureStatus.CaptureID, StartedAt: now,
			StartFrameID: startFrameID, ActivityStartFrameID: startFrameID, Status: "active", AnalysisMode: mode,
		},
		"receiver_unchanged": true, "analysis_mode": mode,
	})
}

func (a *App) handleActivitySessionEnd(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var request struct {
		SessionID int64 `json:"session_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.SessionID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A valid session_id is required; no session was ended"})
		return
	}
	if a.capture != nil { a.capture.activityMu.Lock(); defer a.capture.activityMu.Unlock() }
 if otaInstalling(){writeJSON(w,409,map[string]string{"error":"CAN capture is paused for software installation"});return}
	// Resolve the selected session's network before draining that receiver.
	var interfaceName string
	if err := a.db.QueryRow(`SELECT interface FROM activity_sessions WHERE id = ? AND status = 'active'`, request.SessionID).Scan(&interfaceName); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "The selected session is not active; no session was ended"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot determine the selected session network: " + err.Error()})
		return
	}
	// Close the recording gate before draining. Restore it if ending fails.
	ended := false
	if a.capture != nil && a.capture.sessionOnly {
		a.capture.setRecording(interfaceName, false)
		defer func(){ if !ended { a.capture.setRecording(interfaceName, true) } }()
	}
	// Drain only the selected network; the other CAN receiver continues normally.
	if a.capture != nil {
		if err := a.capture.waitForSavedFramesOnInterface(interfaceName, 3*time.Second); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
	}
	tx, err := a.db.Begin()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot end activity session: " + err.Error()})
		return
	}
	defer tx.Rollback()

	var id, startFrameID int64
	if err := tx.QueryRow(`
		SELECT id, start_frame_id FROM activity_sessions
		WHERE id = ? AND status = 'active'
	`, request.SessionID).Scan(&id, &startFrameID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "The selected session is not the currently active session; no session was ended"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify selected activity session: " + err.Error()})
		return
	}
	var endFrameID int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM can_frames`).Scan(&endFrameID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish ending frame boundary: " + err.Error()})
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := tx.Exec(`
		UPDATE activity_sessions
		SET status = 'completed', ended_at = ?, end_frame_id = ?
		WHERE id = ? AND status = 'active'
	`, now, endFrameID, id); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save activity session boundary: " + err.Error()})
		return
	}
	if err := tx.Commit(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot commit activity session end: " + err.Error()})
		return
	}
	ended = true
	if a.capture != nil { a.capture.setRecording(interfaceName, false) }
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "session_id": id, "started_at_frame_id": startFrameID,
		"ended_at_frame_id": endFrameID, "ended_at": now,
		"receiver_unchanged": true,
	})
}
