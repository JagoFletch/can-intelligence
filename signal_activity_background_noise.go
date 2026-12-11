package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"time"
)

type backgroundNoiseSignal struct {
	ID int64 `json:"id"`
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	MarkedAt string `json:"marked_at"`
	SourceRunID int64 `json:"source_run_id"`
	SourceStartFrameID int64 `json:"source_start_frame_id"`
	SourceEndFrameID int64 `json:"source_end_frame_id"`
}

type backgroundNoiseSessionRequest struct {
	RunID int64 `json:"run_id"`
	StartFrameID int64 `json:"start_frame_id"`
	EndFrameID int64 `json:"end_frame_id"`
}

func (a *App) handleSignalActivityBackgroundNoise(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`SELECT id, network_id, can_id, is_extended, start_bit,
			bit_length, byte_order, marked_at, source_run_id,
			source_start_frame_id, source_end_frame_id
			FROM signal_activity_background_noise ORDER BY marked_at DESC, id DESC`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read background-noise records: "+err.Error()})
			return
		}
		defer rows.Close()
		items := make([]backgroundNoiseSignal, 0)
		for rows.Next() {
			var item backgroundNoiseSignal
			var extended int
			if err := rows.Scan(&item.ID, &item.NetworkID, &item.CANID, &extended,
				&item.StartBit, &item.BitLength, &item.ByteOrder, &item.MarkedAt,
				&item.SourceRunID, &item.SourceStartFrameID, &item.SourceEndFrameID); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read background-noise record: "+err.Error()})
				return
			}
			item.Extended = extended != 0
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot finish reading background-noise records: "+err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"background_noise":items, "count":len(items)})

	case http.MethodPost:
		var request backgroundNoiseSessionRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil ||
			request.RunID <= 0 || request.StartFrameID < 0 || request.EndFrameID <= request.StartFrameID {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"A valid analysis run and completed frame range are required"})
			return
		}
		var runStatus string
		if err := a.db.QueryRow(`SELECT status FROM signal_analysis_runs WHERE id=?`, request.RunID).Scan(&runStatus); err != nil {
			if err == sql.ErrNoRows {
				writeJSON(w, http.StatusConflict, map[string]string{"error":"The analysis run for this test window no longer exists"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot verify analysis run: "+err.Error()})
			return
		}
		if runStatus != "completed" {
			writeJSON(w, http.StatusConflict, map[string]string{"error":"The analysis run must be completed before learning background noise"})
			return
		}
		// Evaluate every candidate field against its own decoded values. A stable
		// field is eligible only after at least three valid observations; a changing
		// field sharing the same CAN message is never classified as background noise.
		rows, err := a.db.Query(`
			SELECT COALESCE(m.network_id,0), m.can_id, m.is_extended,
				sc.start_bit, sc.bit_length, sc.byte_order, f.data
			FROM can_frames f
			LEFT JOIN captures c ON c.id=f.capture_id
			JOIN can_messages m ON m.can_id=f.can_id
				AND m.is_extended=f.is_extended
				AND COALESCE(m.network_id,0)=COALESCE(c.network_id,0)
			JOIN signal_candidates sc ON sc.message_id=m.id AND sc.run_id=?
			WHERE f.id>? AND f.id<=? AND f.is_remote=0 AND f.is_error=0
			ORDER BY COALESCE(m.network_id,0), m.can_id, m.is_extended, sc.start_bit, f.id`,
			request.RunID, request.StartFrameID, request.EndFrameID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot inspect signal values during the test window: "+err.Error()})
			return
		}
		type fieldIdentity struct {
			networkID int64
			canID int64
			extended bool
			startBit int
			bitLength int
			byteOrder string
		}
		type fieldStats struct {
			observations int
			firstValue uint64
			stable bool
			hasValue bool
		}
		stats := make(map[fieldIdentity]*fieldStats)
		for rows.Next() {
			var key fieldIdentity
			var extended int
			var data []byte
			if err := rows.Scan(&key.networkID, &key.canID, &extended,
				&key.startBit, &key.bitLength, &key.byteOrder, &data); err != nil {
				_ = rows.Close()
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read signal observation: "+err.Error()})
				return
			}
			key.extended = extended != 0
			value, ok := signalValue(data, signalCandidate{StartBit:key.startBit, BitLength:key.bitLength, ByteOrder:key.byteOrder})
			if !ok { continue }
			field := stats[key]
			if field == nil {
				field = &fieldStats{stable:true}
				stats[key] = field
			}
			if !field.hasValue {
				field.firstValue = value
				field.hasValue = true
			} else if field.firstValue != value {
				field.stable = false
			}
			field.observations++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot finish reading signal observations: "+err.Error()})
			return
		}
		_ = rows.Close()
		items := make([]backgroundNoiseSignal, 0, len(stats))
		for key, field := range stats {
			if !field.stable || field.observations < 3 { continue }
			items = append(items, backgroundNoiseSignal{
				NetworkID:key.networkID, CANID:key.canID, Extended:key.extended,
				StartBit:key.startBit, BitLength:key.bitLength, ByteOrder:key.byteOrder,
			})
		}
		tx, err := a.db.Begin()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot begin background-noise save: "+err.Error()})
			return
		}
		added := 0
		markedAt := time.Now().UTC().Format(time.RFC3339Nano)
		for _, item := range items {
			result, execErr := tx.Exec(`INSERT INTO signal_activity_background_noise
				(network_id, can_id, is_extended, start_bit, bit_length, byte_order,
				 marked_at, source_run_id, source_start_frame_id, source_end_frame_id)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
				DO NOTHING`,
				item.NetworkID, item.CANID, backgroundNoiseBoolInt(item.Extended), item.StartBit, item.BitLength,
				item.ByteOrder, markedAt, request.RunID, request.StartFrameID, request.EndFrameID)
			if execErr != nil {
				_ = tx.Rollback()
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot save background-noise identity: "+execErr.Error()})
				return
			}
			if count, _ := result.RowsAffected(); count > 0 { added++ }
		}
		if err := tx.Commit(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot commit background-noise session: "+err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":true, "observed":len(items), "added":added,
			"already_present":len(items)-added, "raw_frames_retained":true,
		})

	case http.MethodDelete:
		var request struct {
			ID int64 `json:"id"`
			All bool `json:"all"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || (!request.All && request.ID <= 0) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"Provide a valid record id or set all=true to reset all background-noise classifications"})
			return
		}
		if request.All {
			result, err := a.db.Exec(`DELETE FROM signal_activity_background_noise`)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot reset background-noise classifications: "+err.Error()})
				return
			}
			affected, _ := result.RowsAffected()
			writeJSON(w, http.StatusOK, map[string]any{"ok":true,"reset":true,"restored":affected,"raw_frames_retained":true})
			return
		}
		result, err := a.db.Exec(`DELETE FROM signal_activity_background_noise WHERE id=?`, request.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot restore background-noise signal: "+err.Error()})
			return
		}
		affected, _ := result.RowsAffected()
		if affected == 0 {
			writeJSON(w, http.StatusNotFound, map[string]string{"error":"Background-noise record was not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok":true,"restored":true})
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error":"GET, POST or DELETE required"})
	}
}

func backgroundNoiseBoolInt(value bool) int {
	if value { return 1 }
	return 0
}
