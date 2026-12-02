package main

import (
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
)

type databaseSummary struct {
	Frames       int64 `json:"frames"`
	Captures     int64 `json:"captures"`
	Networks     int64 `json:"networks"`
	Messages     int64 `json:"messages"`
	Signals      int64 `json:"signals"`
	Observations int64 `json:"observations"`
}

type databaseCapture struct {
	ID          int64  `json:"id"`
	StartedAt   string `json:"started_at"`
	EndedAt     string `json:"ended_at"`
	Interface   string `json:"interface"`
	Mode        string `json:"mode"`
	Bitrate     *int64 `json:"bitrate"`
	FrameCount  int64  `json:"frame_count"`
	NetworkName string `json:"network_name"`
	Description string `json:"description"`
}

type databaseFrame struct {
	ID        int64  `json:"id"`
	CaptureID int64  `json:"capture_id"`
	Timestamp string `json:"timestamp"`
	Interface string `json:"interface"`
	CANID     string `json:"can_id"`
	Format    string `json:"format"`
	Remote    bool   `json:"remote"`
	Error     bool   `json:"error"`
	DLC       int    `json:"dlc"`
	Data      string `json:"data"`
}

type messageDLC struct {
	DLC        int   `json:"dlc"`
	FrameCount int64 `json:"frame_count"`
}

type discoveredMessage struct {
	ID          int64        `json:"id"`
	NetworkName string       `json:"network_name"`
	Interface   string       `json:"interface"`
	CANID       string       `json:"can_id"`
	Format      string       `json:"format"`
	TotalFrames int64        `json:"total_frames"`
	FirstSeen   string       `json:"first_seen"`
	LastSeen    string       `json:"last_seen"`
	Description string       `json:"description"`
	Confidence  float64      `json:"confidence"`
	SignalCount int64        `json:"signal_count"`
	DLCStats    []messageDLC `json:"dlc_stats"`
}

func (a *App) handleDatabaseSummary(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var result databaseSummary
	queries := []struct {
		query string
		dest  *int64
	}{
		{"SELECT COUNT(*) FROM can_frames", &result.Frames},
		{"SELECT COUNT(*) FROM captures", &result.Captures},
		{"SELECT COUNT(*) FROM networks", &result.Networks},
		{"SELECT COUNT(*) FROM can_messages", &result.Messages},
		{"SELECT COUNT(*) FROM signals", &result.Signals},
		{"SELECT COUNT(*) FROM observations", &result.Observations},
	}

	for _, item := range queries {
		if err := a.db.QueryRow(item.query).Scan(item.dest); err != nil {
			http.Error(w, "Cannot read database totals: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	writeJSON(w, http.StatusOK, result)
}

func (a *App) handleDatabaseCaptures(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := a.db.Query(`
		SELECT c.id, c.started_at, COALESCE(c.ended_at, ''),
		       c.interface, c.mode, c.bitrate, c.frame_count,
		       COALESCE(n.name, 'Unassigned network'),
		       COALESCE(c.description, '')
		FROM captures c
		LEFT JOIN networks n ON n.id = c.network_id
		ORDER BY c.id DESC
		LIMIT 50
	`)
	if err != nil {
		http.Error(w, "Cannot read capture history: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	result := make([]databaseCapture, 0)
	for rows.Next() {
		var item databaseCapture
		if err := rows.Scan(
			&item.ID, &item.StartedAt, &item.EndedAt,
			&item.Interface, &item.Mode, &item.Bitrate,
			&item.FrameCount, &item.NetworkName, &item.Description,
		); err != nil {
			http.Error(w, "Cannot read capture record: "+err.Error(), http.StatusInternalServerError)
			return
		}
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		http.Error(w, "Cannot finish reading capture history: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"captures": result})
}

func (a *App) handleDatabaseFrames(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	limit := 50
	if value := r.URL.Query().Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 200 {
			http.Error(w, "Limit must be between 1 and 200", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	rows, err := a.db.Query(`
		SELECT f.id, COALESCE(f.capture_id, 0), f.timestamp,
		       f.interface, f.can_id, f.is_extended,
		       f.is_remote, f.is_error, f.dlc, f.data
		FROM can_frames f
		ORDER BY f.id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		http.Error(w, "Cannot read stored frames: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	result := make([]databaseFrame, 0)
	for rows.Next() {
		var item databaseFrame
		var canID int64
		var extended, remote, frameError int
		var data []byte

		if err := rows.Scan(
			&item.ID, &item.CaptureID, &item.Timestamp,
			&item.Interface, &canID, &extended,
			&remote, &frameError, &item.DLC, &data,
		); err != nil {
			http.Error(w, "Cannot read stored frame: "+err.Error(), http.StatusInternalServerError)
			return
		}

		item.CANID = fmt.Sprintf("0x%X", canID)
		item.Format = "Standard"
		if extended != 0 {
			item.Format = "Extended"
		}
		item.Remote = remote != 0
		item.Error = frameError != 0
		item.Data = hex.EncodeToString(data)
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		http.Error(w, "Cannot finish reading stored frames: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"frames": result, "limit": limit})
}

func (a *App) handleDiscoveredMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := a.db.Query(`
		SELECT m.id, COALESCE(n.name, 'Unassigned network')
			   , COALESCE(n.interface, '')
			   , m.can_id, m.is_extended, m.total_frames
			   , COALESCE(m.first_seen, '')
			   , COALESCE(m.last_seen, '')
			   , COALESCE(m.description, '')
			   , m.confidence
			   , (SELECT COUNT(*) FROM signals s WHERE s.message_id = m.id)
			   , d.dlc, d.frame_count
		FROM (
			SELECT id, network_id, can_id, is_extended,
			       total_frames, first_seen, last_seen,
			       description, confidence
			FROM can_messages
			ORDER BY total_frames DESC, can_id, is_extended
			LIMIT 500
		) m
		LEFT JOIN networks n ON n.id = m.network_id
		LEFT JOIN message_dlc_stats d ON d.message_id = m.id
		ORDER BY m.total_frames DESC, m.can_id, m.is_extended, d.dlc
	`)
	if err != nil {
		http.Error(w, "Cannot read discovered messages: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	result := make([]discoveredMessage, 0)
	indexByID := make(map[int64]int)

	for rows.Next() {
		var item discoveredMessage
		var canID int64
		var extended int
		var dlc *int
		var dlcCount *int64

		if err := rows.Scan(
			&item.ID, &item.NetworkName, &item.Interface,
			&canID, &extended, &item.TotalFrames,
			&item.FirstSeen, &item.LastSeen,
			&item.Description, &item.Confidence,
			&item.SignalCount, &dlc, &dlcCount,
		); err != nil {
			http.Error(w, "Cannot read discovered message: "+err.Error(), http.StatusInternalServerError)
			return
		}

		position, exists := indexByID[item.ID]
		if !exists {
			item.CANID = fmt.Sprintf("0x%X", canID)
			item.Format = "Standard"
			if extended != 0 {
				item.Format = "Extended"
			}
			item.DLCStats = make([]messageDLC, 0)
			result = append(result, item)
			position = len(result) - 1
			indexByID[item.ID] = position
		}

		if dlc != nil && dlcCount != nil {
			result[position].DLCStats = append(result[position].DLCStats, messageDLC{
				DLC:        *dlc,
				FrameCount: *dlcCount,
			})
		}
	}
	if err := rows.Err(); err != nil {
		http.Error(w, "Cannot finish reading discovered messages: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"messages": result})
}
