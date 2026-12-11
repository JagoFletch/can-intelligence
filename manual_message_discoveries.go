package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

type manualMessageDiscovery struct {
	ID int64 `json:"id"`
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	Name string `json:"name"`
	Category string `json:"category"`
	Description string `json:"description"`
	SourceSessionID int64 `json:"source_session_id"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

type saveManualMessageDiscoveryRequest struct {
	SessionID int64 `json:"session_id"`
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	Name string `json:"name"`
	Category string `json:"category"`
	Description string `json:"description"`
}

func (a *App) handleManualMessageDiscoveries(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`SELECT id, network_id, can_id, is_extended, name, category,
			description, source_session_id, created_at, updated_at
			FROM manual_message_discoveries ORDER BY category, name, id`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read manual discoveries: "+err.Error()})
			return
		}
		defer rows.Close()
		items := make([]manualMessageDiscovery, 0)
		for rows.Next() {
			var item manualMessageDiscovery
			var extended int
			if err := rows.Scan(&item.ID, &item.NetworkID, &item.CANID, &extended,
				&item.Name, &item.Category, &item.Description, &item.SourceSessionID,
				&item.CreatedAt, &item.UpdatedAt); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read manual discovery: "+err.Error()})
				return
			}
			item.Extended = extended != 0
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot finish reading manual discoveries: "+err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"discoveries":items,"count":len(items)})

	case http.MethodPost:
		var request saveManualMessageDiscoveryRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"Invalid message discovery"})
			return
		}
		request.Name = strings.TrimSpace(request.Name)
		request.Category = strings.TrimSpace(request.Category)
		request.Description = strings.TrimSpace(request.Description)
		if request.SessionID <= 0 || request.NetworkID <= 0 ||
			request.CANID < 0 || request.CANID > 0x1fffffff ||
			request.Name == "" || len(request.Name) > 120 ||
			request.Category == "" || len(request.Category) > 80 ||
			len(request.Description) > 500 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"A session, valid CAN message, name (up to 120 characters), category (up to 80 characters) and description (up to 500 characters) are required"})
			return
		}

		var sessionNetworkID, startFrameID, endFrameID int64
		var status string
		err := a.db.QueryRow(`SELECT network_id, start_frame_id,
			COALESCE(end_frame_id, (SELECT COALESCE(MAX(id),0) FROM can_frames)), status
			FROM activity_sessions WHERE id=?`, request.SessionID).Scan(
			&sessionNetworkID, &startFrameID, &endFrameID, &status)
		if err == sql.ErrNoRows {
			writeJSON(w, http.StatusNotFound, map[string]string{"error":"Activity session was not found"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot verify activity session: "+err.Error()})
			return
		}
		if status != "completed" && status != "interrupted" {
			writeJSON(w, http.StatusConflict, map[string]string{"error":"End the activity session before registering a discovery"})
			return
		}
		if sessionNetworkID != request.NetworkID {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"Selected CAN message does not belong to this session's network"})
			return
		}
		var observed int
		if err := a.db.QueryRow(`SELECT EXISTS(
			SELECT 1 FROM can_frames f
			JOIN captures c ON c.id=f.capture_id
			WHERE c.network_id=? AND f.can_id=? AND f.is_extended=?
			  AND f.id>=? AND f.id<=? AND f.is_remote=0 AND f.is_error=0
		)`, request.NetworkID, request.CANID, backgroundNoiseBoolInt(request.Extended),
			startFrameID, endFrameID).Scan(&observed); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot verify message evidence: "+err.Error()})
			return
		}
		if observed == 0 {
			writeJSON(w, http.StatusConflict, map[string]string{"error":"This CAN message was not observed in the selected session"})
			return
		}

		now := time.Now().UTC().Format(time.RFC3339Nano)
		_, err = a.db.Exec(`INSERT INTO manual_message_discoveries
			(network_id, can_id, is_extended, name, category, description,
			 source_session_id, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(network_id, can_id, is_extended) DO UPDATE SET
				name=excluded.name, category=excluded.category,
				description=excluded.description,
				source_session_id=excluded.source_session_id,
				updated_at=excluded.updated_at`,
			request.NetworkID, request.CANID, backgroundNoiseBoolInt(request.Extended),
			request.Name, request.Category, request.Description, request.SessionID, now, now)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot save manual discovery: "+err.Error()})
			return
		}
		var item manualMessageDiscovery
		var extended int
		err = a.db.QueryRow(`SELECT id, network_id, can_id, is_extended, name, category,
			description, source_session_id, created_at, updated_at
			FROM manual_message_discoveries
			WHERE network_id=? AND can_id=? AND is_extended=?`,
			request.NetworkID, request.CANID, backgroundNoiseBoolInt(request.Extended)).Scan(
			&item.ID, &item.NetworkID, &item.CANID, &extended, &item.Name, &item.Category,
			&item.Description, &item.SourceSessionID, &item.CreatedAt, &item.UpdatedAt)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Discovery saved but could not be read back: "+err.Error()})
			return
		}
		item.Extended = extended != 0
		writeJSON(w, http.StatusOK, map[string]any{"ok":true,"discovery":item})

	case http.MethodDelete:
		var request struct { ID int64 `json:"id"` }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.ID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"Provide one valid discovery id"})
			return
		}
		result, err := a.db.Exec(`DELETE FROM manual_message_discoveries WHERE id=?`, request.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot remove manual discovery: "+err.Error()})
			return
		}
		affected, _ := result.RowsAffected()
		if affected == 0 {
			writeJSON(w, http.StatusNotFound, map[string]string{"error":"Manual discovery was not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok":true,"removed":true})
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error":"GET, POST or DELETE required"})
	}
}
