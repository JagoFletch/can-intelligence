package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

type activityGridFieldFilter struct {
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	Status string `json:"status"`
	LastValue int `json:"last_value"`
	LastCheckedFrameID int64 `json:"last_checked_frame_id"`
	ReactivatedAtFrameID *int64 `json:"reactivated_at_frame_id,omitempty"`
	ReactivatedValue *int `json:"reactivated_value,omitempty"`
}

func activityGridFieldValue(data []byte, dlc, startBit, bitLength int) (int, bool) {
	if dlc < 0 || dlc > 8 || startBit < 0 || startBit >= 64 || (bitLength != 1 && bitLength != 8) {
		return 0, false
	}
	if bitLength == 8 && startBit%8 != 0 {
		return 0, false
	}
	byteIndex := startBit / 8
	if byteIndex >= dlc || byteIndex >= len(data) {
		return 0, false
	}
	value := data[byteIndex]
	if bitLength == 8 {
		return int(value), true
	}
	return int((value >> uint(startBit%8)) & 1), true
}

func (a *App) handleActivityGridFieldFilter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var req struct {
		SessionID int64 `json:"session_id"`
		CANID int64 `json:"can_id"`
		Extended bool `json:"extended"`
		StartBit int `json:"start_bit"`
		BitLength int `json:"bit_length"`
		Action string `json:"action"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil ||
		req.SessionID <= 0 || req.CANID < 0 || req.CANID > 0x1fffffff ||
		req.StartBit < 0 || req.StartBit >= 64 ||
		(req.BitLength != 1 && req.BitLength != 8) ||
		(req.BitLength == 8 && req.StartBit%8 != 0) ||
		(req.Action != "hide" && req.Action != "unhide") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide a valid session, CAN ID, byte/bit field and hide/unhide action"})
		return
	}
	var networkID int64
	var mode, status string
	if err := a.db.QueryRow("SELECT network_id,analysis_mode,status FROM activity_sessions WHERE id=?", req.SessionID).Scan(&networkID, &mode, &status); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Activity session not found"})
		return
	}
	if mode != activityModeGrid || status != "active" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Field filters require an active Live CAN grid session"})
		return
	}
	if req.Action == "unhide" {
		_, err := a.db.Exec(`UPDATE activity_grid_field_filters SET status='unhidden',updated_at=?
			WHERE session_id=? AND can_id=? AND is_extended=? AND start_bit=? AND bit_length=?`,
			time.Now().UTC().Format(time.RFC3339Nano), req.SessionID, req.CANID, boolInt(req.Extended), req.StartBit, req.BitLength)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot unhide field: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "status": "unhidden"})
		return
	}

	var frameID int64
	var dlc int
	var data []byte
	err := a.db.QueryRow(`SELECT f.id,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id
		WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id>=
		(SELECT start_frame_id FROM activity_sessions WHERE id=?)
		AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id DESC LIMIT 1`,
		networkID, req.CANID, boolInt(req.Extended), req.SessionID).Scan(&frameID, &dlc, &data)
	if err == sql.ErrNoRows {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "This field has not appeared in the selected session yet"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read latest field value: " + err.Error()})
		return
	}
	value, ok := activityGridFieldValue(data, dlc, req.StartBit, req.BitLength)
	if !ok {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The selected field is not present in the latest CAN frame"})
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err = a.db.Exec(`INSERT INTO activity_grid_field_filters
		(session_id,can_id,is_extended,start_bit,bit_length,status,last_value,last_checked_frame_id,created_at,updated_at)
		VALUES(?,?,?,?,?,'hidden',?,?,?,?)
		ON CONFLICT(session_id,can_id,is_extended,start_bit,bit_length) DO UPDATE SET
		status='hidden',last_value=excluded.last_value,last_checked_frame_id=excluded.last_checked_frame_id,
		reactivated_at_frame_id=NULL,reactivated_value=NULL,updated_at=excluded.updated_at`,
		req.SessionID, req.CANID, boolInt(req.Extended), req.StartBit, req.BitLength, value, frameID, now, now)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save field filter: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "status": "hidden", "last_value": value, "last_checked_frame_id": frameID})
}

func boolInt(value bool) int {
	if value { return 1 }
	return 0
}

func (a *App) activityGridFieldFilters(sessionID, canID int64, extended bool) ([]activityGridFieldFilter, error) {
	rows, err := a.db.Query(`SELECT start_bit,bit_length,status,last_value,last_checked_frame_id,
		reactivated_at_frame_id,reactivated_value
		FROM activity_grid_field_filters WHERE session_id=? AND can_id=? AND is_extended=?
		ORDER BY start_bit,bit_length`, sessionID, canID, boolInt(extended))
	if err != nil { return nil, err }
	defer rows.Close()
	result := []activityGridFieldFilter{}
	for rows.Next() {
		var item activityGridFieldFilter
		var reactivatedAt, reactivatedValue sql.NullInt64
		if err := rows.Scan(&item.StartBit,&item.BitLength,&item.Status,&item.LastValue,&item.LastCheckedFrameID,&reactivatedAt,&reactivatedValue); err != nil { return nil, err }
		item.CANID=canID
		item.Extended=extended
		if reactivatedAt.Valid { v:=reactivatedAt.Int64; item.ReactivatedAtFrameID=&v }
		if reactivatedValue.Valid { v:=int(reactivatedValue.Int64); item.ReactivatedValue=&v }
		result=append(result,item)
	}
	return result, rows.Err()
}

func (f activityGridFieldFilter) label() string {
	if f.BitLength == 8 { return fmt.Sprintf("Byte %d",f.StartBit/8) }
	return fmt.Sprintf("Bit %d",f.StartBit)
}

func parseGridFieldFilterQuery(r *http.Request) (int64,int64,bool,error) {
	sid,err:=strconv.ParseInt(r.URL.Query().Get("session_id"),10,64)
	if err!=nil || sid<=0 { return 0,0,false,fmt.Errorf("valid session_id required") }
	cid,err:=strconv.ParseInt(r.URL.Query().Get("can_id"),0,64)
	if err!=nil || cid<0 { return 0,0,false,fmt.Errorf("valid can_id required") }
	return sid,cid,r.URL.Query().Get("extended")=="1",nil
}
