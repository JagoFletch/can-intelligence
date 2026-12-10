package main

import (
	"database/sql"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

type liveCANMessageActivity struct {
	NetworkID int64  `json:"network_id"`
	CANID     string `json:"can_id"`
	Format    string `json:"format"`
	Frames    int    `json:"frames"`
	LastFrame string `json:"last_frame"`
}

func (a *App) handleSignalActivityLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}

	afterID := int64(0)
	if raw := r.URL.Query().Get("after_id"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "after_id must be a non-negative frame ID"})
			return
		}
		afterID = parsed
	}

	// A new browser session starts at the current end of the stored stream.
	// Historical frames are deliberately not presented as live activity.
	if afterID == 0 {
		if err := a.db.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM can_frames`).Scan(&afterID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish live activity cursor: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"updates": []liveCANMessageActivity{}, "next_frame_id": afterID,
			"server_time": time.Now().UTC().Format(time.RFC3339Nano),
			"note": "Live CAN traffic monitor connected; waiting for new frames.",
		})
		return
	}

	rows, err := a.db.Query(`
		SELECT f.id, f.timestamp, COALESCE(c.network_id, 0), f.can_id,
		       f.is_extended, f.is_remote, f.is_error
		FROM can_frames f
		LEFT JOIN captures c ON c.id = f.capture_id
		WHERE f.id > ?
		ORDER BY f.id ASC
		LIMIT 5000
	`, afterID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read live CAN activity: " + err.Error()})
		return
	}
	defer rows.Close()

	type activityKey struct {
		networkID int64
		canID     int64
		extended  bool
	}
	activity := make(map[activityKey]*liveCANMessageActivity)
	order := make([]activityKey, 0)
	nextID := afterID
	totalFrames := 0
	for rows.Next() {
		var frameID, networkID, canID int64
		var timestamp string
		var extended, remote, errorFrame int
		if err := rows.Scan(&frameID, &timestamp, &networkID, &canID, &extended, &remote, &errorFrame); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read live CAN activity row: " + err.Error()})
			return
		}
		if frameID > nextID {
			nextID = frameID
		}
		if remote != 0 || errorFrame != 0 {
			continue
		}
		key := activityKey{networkID: networkID, canID: canID, extended: extended != 0}
		item := activity[key]
		if item == nil {
			format := "Standard"
			if extended != 0 {
				format = "Extended"
			}
			item = &liveCANMessageActivity{
				NetworkID: networkID,
				CANID: fmt.Sprintf("0x%X", canID),
				Format: format,
			}
			activity[key] = item
			order = append(order, key)
		}
		item.Frames++
		item.LastFrame = timestamp
		totalFrames++
	}
	if err := rows.Err(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading live CAN activity: " + err.Error()})
		return
	}

	updates := make([]liveCANMessageActivity, 0, len(order))
	for _, key := range order {
		updates = append(updates, *activity[key])
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"updates": updates, "frames": totalFrames, "next_frame_id": nextID,
		"server_time": time.Now().UTC().Format(time.RFC3339Nano),
		"limited": totalFrames >= 5000,
	})
}
