package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"time"
)

func backgroundNoiseBoolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

type manualBackgroundNoise struct {
	ID         int64  `json:"id"`
	NetworkID  int64  `json:"network_id"`
	CANID      int64  `json:"can_id"`
	Extended   bool   `json:"extended"`
	StartBit   int    `json:"start_bit"`
	BitLength  int    `json:"bit_length"`
	ByteOrder  string `json:"byte_order"`
	MarkedAt   string `json:"marked_at"`
	SessionID  int64  `json:"source_session_id"`
}

type markBackgroundNoiseRequest struct {
	SessionID int64  `json:"session_id"`
	NetworkID int64  `json:"network_id"`
	CANID     int64  `json:"can_id"`
	Extended  bool   `json:"extended"`
	StartBit  int    `json:"start_bit"`
	BitLength int    `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
}

func (a *App) handleManualBackgroundNoise(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`
			SELECT id, network_id, can_id, is_extended, start_bit,
			       bit_length, byte_order, marked_at, source_session_id
			FROM activity_background_noise
			ORDER BY marked_at DESC, id DESC
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read manual background-noise exclusions: " + err.Error()})
			return
		}
		defer rows.Close()
		items := make([]manualBackgroundNoise, 0)
		for rows.Next() {
			var item manualBackgroundNoise
			var extended int
			if err := rows.Scan(&item.ID, &item.NetworkID, &item.CANID, &extended,
				&item.StartBit, &item.BitLength, &item.ByteOrder, &item.MarkedAt, &item.SessionID); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read background-noise exclusion: " + err.Error()})
				return
			}
			item.Extended = extended != 0
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading exclusions: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"background_noise": items, "count": len(items)})

	case http.MethodPost:
		var request markBackgroundNoiseRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid background-noise selection"})
			return
		}
		if request.SessionID <= 0 || request.NetworkID <= 0 || request.CANID < 0 ||
			request.CANID > 0x1fffffff || request.StartBit < 0 ||
			request.StartBit >= 64 || (request.BitLength != 1 && request.BitLength != 8) ||
			request.ByteOrder != "little_endian" ||
			(request.BitLength == 8 && request.StartBit%8 != 0) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Select one active bit or one active, byte-aligned 8-bit byte from a session"})
			return
		}

		var startFrameID, endFrameID int64
		var sessionNetworkID int64
		var sessionStatus string
		err := a.db.QueryRow(`
			SELECT network_id, start_frame_id, COALESCE(end_frame_id, 0), status
			FROM activity_sessions WHERE id = ?
		`, request.SessionID).Scan(&sessionNetworkID, &startFrameID, &endFrameID, &sessionStatus)
		if err == sql.ErrNoRows {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Activity session was not found"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify activity session: " + err.Error()})
			return
		}
		if sessionStatus != "completed" && sessionStatus != "interrupted" {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "End the activity session before marking background noise"})
			return
		}
		if sessionNetworkID != request.NetworkID {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Selected message does not belong to this session's network"})
			return
		}

		rows, err := a.db.Query(`
			SELECT f.data
			FROM can_frames f
			JOIN captures c ON c.id = f.capture_id
			WHERE c.network_id = ? AND f.can_id = ? AND f.is_extended = ?
			  AND f.id >= ? AND f.id <= ?
			  AND f.is_remote = 0 AND f.is_error = 0
			ORDER BY f.id
		`, request.NetworkID, request.CANID, backgroundNoiseBoolInt(request.Extended),
			startFrameID, endFrameID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify selected field activity: " + err.Error()})
			return
		}

		samples := 0
		changes := 0
		var lastValue int
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil {
				_ = rows.Close()
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read selected CAN field: " + err.Error()})
				return
			}
			byteIndex := request.StartBit / 8
			if byteIndex >= len(data) {
				continue
			}
			value := int(data[byteIndex])
			if request.BitLength == 1 {
				value = (value >> uint(request.StartBit%8)) & 1
			}
			if samples == 0 {
				lastValue = value
			} else if value != lastValue {
				changes++
			}
			lastValue = value
			samples++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish verifying selected field activity: " + err.Error()})
			return
		}
		_ = rows.Close()
		if samples < 2 || changes == 0 {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": "This selection did not change during the chosen session; only active bits and bytes can be marked as background noise",
				"samples": samples, "changes": changes,
			})
			return
		}

		markedAt := time.Now().UTC().Format(time.RFC3339Nano)
		result, err := a.db.Exec(`
			INSERT INTO activity_background_noise
				(network_id, can_id, is_extended, start_bit, bit_length,
				 byte_order, marked_at, source_session_id)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
			DO NOTHING
		`, request.NetworkID, request.CANID, backgroundNoiseBoolInt(request.Extended),
			request.StartBit, request.BitLength, request.ByteOrder, markedAt, request.SessionID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save manual background-noise exclusion: " + err.Error()})
			return
		}
		added, _ := result.RowsAffected()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "added": added > 0, "already_present": added == 0,
			"selection": map[string]any{
				"network_id": request.NetworkID, "can_id": request.CANID,
				"extended": request.Extended, "start_bit": request.StartBit,
				"bit_length": request.BitLength, "byte_order": request.ByteOrder,
			},
			"samples": samples, "changes": changes,
			"raw_frames_retained": true,
		})

	case http.MethodDelete:
		var request struct {
			ID int64 `json:"id"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.ID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide one valid exclusion id; bulk reset is not supported here"})
			return
		}
		result, err := a.db.Exec(`DELETE FROM activity_background_noise WHERE id = ?`, request.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot remove background-noise exclusion: " + err.Error()})
			return
		}
		affected, _ := result.RowsAffected()
		if affected == 0 {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Background-noise exclusion was not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": true})
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET, POST or DELETE required"})
	}
}
