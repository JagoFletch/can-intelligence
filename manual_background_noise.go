package main

import (
	"database/sql"
	"fmt"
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
			ID  int64 `json:"id"`
			All bool  `json:"all"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide an exclusion id or explicitly request all=true"})
			return
		}
		var result sql.Result
		var err error
		if request.All {
			result, err = a.db.Exec(`DELETE FROM activity_background_noise`)
		} else if request.ID > 0 {
			result, err = a.db.Exec(`DELETE FROM activity_background_noise WHERE id = ?`, request.ID)
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide one valid exclusion id or explicitly request all=true"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot remove background-noise exclusions: " + err.Error()})
			return
		}
		affected, _ := result.RowsAffected()
		if !request.All && affected == 0 {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Background-noise exclusion was not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": affected, "all": request.All})
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET, POST or DELETE required"})
	}
}


// handleBulkManualBackgroundNoise registers active individual bits from the
// messages currently displayed. It deliberately never creates whole-message
// or byte-wide exclusions.
func (a *App) handleBulkManualBackgroundNoise(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var request struct {
		SessionID  int64 `json:"session_id"`
		Selections []markBackgroundNoiseRequest `json:"selections"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil ||
		request.SessionID <= 0 || len(request.Selections) == 0 || len(request.Selections) > 4096 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide a valid session_id and between 1 and 4096 active bit selections"})
		return
	}

	var networkID, startFrameID, endFrameID int64
	var status string
	err := a.db.QueryRow(`
		SELECT network_id, start_frame_id, COALESCE(end_frame_id, 0), status
		FROM activity_sessions WHERE id = ?
	`, request.SessionID).Scan(&networkID, &startFrameID, &endFrameID, &status)
	if err == sql.ErrNoRows {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Activity session was not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify activity session: " + err.Error()})
		return
	}
	if status != "active" && status != "completed" && status != "interrupted" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The selected session cannot accept background-noise exclusions"})
		return
	}
	if status == "active" {
		if err := a.db.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM can_frames`).Scan(&endFrameID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish current frame boundary: " + err.Error()})
			return
		}
	}

	tx, err := a.db.Begin()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot begin bulk exclusion: " + err.Error()})
		return
	}
	defer tx.Rollback()

	added, alreadyExcluded, inactive := 0, 0, 0
	seen := make(map[string]bool)
	for _, selection := range request.Selections {
		if selection.SessionID != 0 && selection.SessionID != request.SessionID ||
			selection.NetworkID != networkID || selection.CANID < 0 || selection.CANID > 0x1fffffff ||
			selection.StartBit < 0 || selection.StartBit >= 64 || selection.BitLength != 1 ||
			selection.ByteOrder != "little_endian" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Bulk exclusions accept only valid individual bits from the selected session network"})
			return
		}
		identity := fmt.Sprintf("%d:%d:%t:%d", selection.NetworkID, selection.CANID, selection.Extended, selection.StartBit)
		if seen[identity] {
			continue
		}
		seen[identity] = true

		rows, err := tx.Query(`
			SELECT f.data
			FROM can_frames f
			JOIN captures c ON c.id = f.capture_id
			WHERE c.network_id = ? AND f.can_id = ? AND f.is_extended = ?
			  AND f.id >= ? AND f.id <= ?
			  AND f.is_remote = 0 AND f.is_error = 0
			ORDER BY f.id
		`, networkID, selection.CANID, backgroundNoiseBoolInt(selection.Extended), startFrameID, endFrameID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify active bit: " + err.Error()})
			return
		}
		samples, changes, last := 0, 0, -1
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil {
				_ = rows.Close()
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read active bit: " + err.Error()})
				return
			}
			byteIndex := selection.StartBit / 8
			if byteIndex >= len(data) {
				continue
			}
			value := (int(data[byteIndex]) >> uint(selection.StartBit%8)) & 1
			if samples > 0 && value != last {
				changes++
			}
			last = value
			samples++
		}
		rowsErr := rows.Err()
		_ = rows.Close()
		if rowsErr != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish verifying active bit: " + rowsErr.Error()})
			return
		}
		if samples < 2 || changes == 0 {
			inactive++
			continue
		}
		result, err := tx.Exec(`
			INSERT INTO activity_background_noise
				(network_id, can_id, is_extended, start_bit, bit_length, byte_order, marked_at, source_session_id)
			VALUES (?, ?, ?, ?, 1, 'little_endian', ?, ?)
			ON CONFLICT(network_id, can_id, is_extended, start_bit, bit_length, byte_order) DO NOTHING
		`, networkID, selection.CANID, backgroundNoiseBoolInt(selection.Extended),
			selection.StartBit, time.Now().UTC().Format(time.RFC3339Nano), request.SessionID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save active-bit exclusion: " + err.Error()})
			return
		}
		n, _ := result.RowsAffected()
		if n > 0 { added++ } else { alreadyExcluded++ }
	}
	if err := tx.Commit(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot commit bulk exclusions: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "added": added, "already_excluded": alreadyExcluded,
		"unchanged_or_missing": inactive, "raw_frames_retained": true,
	})
}
