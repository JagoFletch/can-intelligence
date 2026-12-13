package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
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
	if mode != activityModeGrid || (status != "active" && req.Action == "hide") {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Hiding fields requires an active Live CAN grid session"})
		return
	}
	if req.Action == "unhide" {
		_, err := a.db.Exec(`UPDATE activity_grid_field_filters SET status='unhidden',updated_at=?
			WHERE session_id=? AND can_id=? AND is_extended=? AND start_bit=? AND bit_length=?`,
			time.Now().UTC().Format(time.RFC3339Nano), req.SessionID, req.CANID, activityGridBoolInt(req.Extended), req.StartBit, req.BitLength)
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
		networkID, req.CANID, activityGridBoolInt(req.Extended), req.SessionID).Scan(&frameID, &dlc, &data)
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
		req.SessionID, req.CANID, activityGridBoolInt(req.Extended), req.StartBit, req.BitLength, value, frameID, now, now)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save field filter: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "status": "hidden", "last_value": value, "last_checked_frame_id": frameID})
}

func activityGridBoolInt(value bool) int {
	if value { return 1 }
	return 0
}

func (a *App) activityGridFieldFilters(sessionID, canID int64, extended bool) ([]activityGridFieldFilter, error) {
	rows, err := a.db.Query(`SELECT start_bit,bit_length,status,last_value,last_checked_frame_id,
		reactivated_at_frame_id,reactivated_value
		FROM activity_grid_field_filters WHERE session_id=? AND can_id=? AND is_extended=?
		ORDER BY start_bit,bit_length`, sessionID, canID, activityGridBoolInt(extended))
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


func addStableGridFieldFilters(tx *sql.Tx, networkID, sessionID, canID int64, extended int, startFrameID, boundaryFrameID int64, now string) (int, error) {
	type fieldSamples struct {
		samples int
		first byte
		last byte
		stable bool
		seen bool
	}
	var bytes [8]fieldSamples
	var bits [64]fieldSamples
	frameCount := 0
	lastFrameID := int64(0)
	rows, err := tx.Query(`SELECT f.id,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id
		WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id>=? AND f.id<=?
		AND f.is_remote=0 AND f.is_error=0
		ORDER BY f.id DESC LIMIT 1000`, networkID, canID, extended, startFrameID, boundaryFrameID)
	if err != nil { return 0, err }
	for rows.Next() {
		var frameID int64
		var dlc int
		var data []byte
		if err := rows.Scan(&frameID,&dlc,&data); err != nil { _=rows.Close(); return 0,err }
		if frameCount == 0 { lastFrameID = frameID }
		frameCount++
		if dlc < 0 { dlc = 0 }; if dlc > 8 { dlc = 8 }; if len(data) > dlc { data = data[:dlc] }; if len(data) > 8 { data = data[:8] }
		for byteIndex := 0; byteIndex < 8; byteIndex++ {
			if byteIndex >= dlc || byteIndex >= len(data) { continue }
			value := data[byteIndex]
			b := &bytes[byteIndex]
			if !b.seen { b.seen=true; b.first=value; b.last=value; b.stable=true } else if b.first != value { b.stable=false }
			b.samples++
			for bitIndex := 0; bitIndex < 8; bitIndex++ {
				position := byteIndex*8+bitIndex
				bitValue := (value >> uint(bitIndex)) & 1
				v := &bits[position]
				if !v.seen { v.seen=true; v.first=bitValue; v.last=bitValue; v.stable=true } else if v.first != bitValue { v.stable=false }
				v.samples++
			}
		}
	}
	if err := rows.Err(); err != nil { _=rows.Close(); return 0,err }
	if err := rows.Close(); err != nil { return 0,err }
	if frameCount == 0 { return 0,nil }
	added := 0
	for byteIndex := 0; byteIndex < 8; byteIndex++ {
		b := bytes[byteIndex]
		if b.seen && b.samples == frameCount && b.stable {
			_,err=tx.Exec(`INSERT INTO activity_grid_field_filters
				(session_id,can_id,is_extended,start_bit,bit_length,status,last_value,last_checked_frame_id,created_at,updated_at)
				VALUES(?,?,?,?,?,'hidden',?,?,?,?)
				ON CONFLICT(session_id,can_id,is_extended,start_bit,bit_length) DO UPDATE SET
				status='hidden',last_value=excluded.last_value,last_checked_frame_id=excluded.last_checked_frame_id,
				reactivated_at_frame_id=NULL,reactivated_value=NULL,updated_at=excluded.updated_at`,
				sessionID,canID,extended,byteIndex*8,8,int(b.last),lastFrameID,now,now)
			if err != nil { return added,err }; added++
			continue
		}
		for bitIndex := 0; bitIndex < 8; bitIndex++ {
			position := byteIndex*8+bitIndex
			v := bits[position]
			if !v.seen || v.samples != frameCount || !v.stable { continue }
			_,err=tx.Exec(`INSERT INTO activity_grid_field_filters
				(session_id,can_id,is_extended,start_bit,bit_length,status,last_value,last_checked_frame_id,created_at,updated_at)
				VALUES(?,?,?,?,?,'hidden',?,?,?,?)
				ON CONFLICT(session_id,can_id,is_extended,start_bit,bit_length) DO UPDATE SET
				status='hidden',last_value=excluded.last_value,last_checked_frame_id=excluded.last_checked_frame_id,
				reactivated_at_frame_id=NULL,reactivated_value=NULL,updated_at=excluded.updated_at`,
				sessionID,canID,extended,position,1,int(v.last),lastFrameID,now,now)
			if err != nil { return added,err }; added++
		}
	}
	return added,nil
}

func resetReactivatedGridFields(tx *sql.Tx, networkID, sessionID, boundaryFrameID int64, now string) error {
	rows, err := tx.Query(`SELECT can_id,is_extended,start_bit,bit_length FROM activity_grid_field_filters
		WHERE session_id=? AND status='reactivated'`,sessionID)
	if err != nil { return err }
	type field struct { canID int64; extended,startBit,bitLength int }
	fields:=[]field{}
	for rows.Next() { var f field; if err:=rows.Scan(&f.canID,&f.extended,&f.startBit,&f.bitLength);err!=nil { _=rows.Close();return err };fields=append(fields,f) }
	if err:=rows.Err();err!=nil { _=rows.Close();return err };if err:=rows.Close();err!=nil{return err}
	for _,f:=range fields {
		var value int
		var frameID int64
		var dlc int
		var data []byte
		err:=tx.QueryRow(`SELECT f.id,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id
			WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id<=?
			AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id DESC LIMIT 1`,
			networkID,f.canID,f.extended,boundaryFrameID).Scan(&frameID,&dlc,&data)
		if err==sql.ErrNoRows { continue };if err!=nil{return err}
		value,ok:=activityGridFieldValue(data,dlc,f.startBit,f.bitLength);if !ok { continue }
		_,err=tx.Exec(`UPDATE activity_grid_field_filters SET status='hidden',last_value=?,last_checked_frame_id=?,
			reactivated_at_frame_id=NULL,reactivated_value=NULL,updated_at=?
			WHERE session_id=? AND can_id=? AND is_extended=? AND start_bit=? AND bit_length=? AND status='reactivated'`,
			value,frameID,now,sessionID,f.canID,f.extended,f.startBit,f.bitLength)
		if err!=nil{return err}
	}
	return nil
}

func convertLegacyGridIDFiltersToFields(db *sql.DB, networkID, sessionID, startFrameID, boundaryFrameID int64) error {
	var legacyCount int
	if err:=db.QueryRow("SELECT COUNT(*) FROM activity_grid_filters WHERE session_id=? AND reason='regular'",sessionID).Scan(&legacyCount);err!=nil{return err}
	if legacyCount==0{return nil}
	tx,err:=db.Begin()
	if err!=nil{return err}
	defer tx.Rollback()
	rows,err:=tx.Query("SELECT can_id,is_extended FROM activity_grid_filters WHERE session_id=? AND reason='regular'",sessionID)
	if err!=nil{return err}
	type candidate struct{canID int64;extended int}
	candidates:=[]candidate{}
	for rows.Next(){var item candidate;if err:=rows.Scan(&item.canID,&item.extended);err!=nil{_=rows.Close();return err};candidates=append(candidates,item)}
	if err:=rows.Err();err!=nil{_=rows.Close();return err}
	if err:=rows.Close();err!=nil{return err}
	now:=time.Now().UTC().Format(time.RFC3339Nano)
	for _,item:=range candidates{
		count,err:=addStableGridFieldFilters(tx,networkID,sessionID,item.canID,item.extended,startFrameID,boundaryFrameID,now)
		if err!=nil{return err}
		if count==0{
			if _,err=tx.Exec("DELETE FROM activity_grid_filters WHERE session_id=? AND can_id=? AND is_extended=? AND reason='regular'",sessionID,item.canID,item.extended);err!=nil{return err}
		}else{
			if _,err=tx.Exec("UPDATE activity_grid_filters SET reason='field_migrated',created_at=? WHERE session_id=? AND can_id=? AND is_extended=? AND reason='regular'",now,sessionID,item.canID,item.extended);err!=nil{return err}
		}
	}
	return tx.Commit()
}
