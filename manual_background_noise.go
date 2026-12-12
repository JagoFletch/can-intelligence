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


// handleBulkManualBackgroundNoise derives and excludes every active individual bit
// directly from the selected session's raw CAN frames. The client supplies only
// the session ID, so neither search filters nor request-size limits can truncate
// the set of fields considered.
func (a *App) handleBulkManualBackgroundNoise(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}

	var request struct {
		SessionID int64 `json:"session_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.SessionID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide a valid session_id"})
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
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The selected activity session cannot accept background-noise exclusions"})
		return
	}
	if status == "active" {
		// Freeze the active session at the latest frame visible in this transaction.
		// This lets the user exclude everything captured up to the button press
		// without ending the live session or touching the receiver.
		if err := a.db.QueryRow(`
			SELECT COALESCE(MAX(f.id), 0)
			FROM can_frames f
			JOIN captures c ON c.id = f.capture_id
			WHERE c.network_id = ?
		`, networkID).Scan(&endFrameID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish current session frame boundary: " + err.Error()})
			return
		}
	}

	type messageKey struct {
		canID    int64
		extended int
	}
	type bitActivity struct {
		previous byte
		seen     bool
		changes  int
	}
	type messageActivity struct {
		bits [64]bitActivity
	}
	messages := make(map[messageKey]*messageActivity)

	rows, err := a.db.Query(`
		SELECT f.can_id, f.is_extended, f.data
		FROM can_frames f
		JOIN captures c ON c.id = f.capture_id
		WHERE c.network_id = ? AND f.id >= ? AND f.id <= ?
		  AND f.is_remote = 0 AND f.is_error = 0
		ORDER BY f.id
	`, networkID, startFrameID, endFrameID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read session CAN frames: " + err.Error()})
		return
	}
	for rows.Next() {
		var canID int64
		var extended int
		var data []byte
		if err := rows.Scan(&canID, &extended, &data); err != nil {
			_ = rows.Close()
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read session CAN frame: " + err.Error()})
			return
		}
		key := messageKey{canID: canID, extended: extended}
		message := messages[key]
		if message == nil {
			message = &messageActivity{}
			messages[key] = message
		}
		dataLength := len(data)
		if dataLength > 8 {
			dataLength = 8
		}
		for byteIndex := 0; byteIndex < dataLength; byteIndex++ {
			value := data[byteIndex]
			for bitIndex := 0; bitIndex < 8; bitIndex++ {
				position := byteIndex*8 + bitIndex
				bit := &message.bits[position]
				current := (value >> uint(bitIndex)) & 1
				if bit.seen && current != bit.previous {
					bit.changes++
				}
				bit.previous = current
				bit.seen = true
			}
		}
		// A missing byte is not a sample of zero. Break continuity so a later
		// reappearing byte cannot create a false transition across a short-DLC frame.
		for position := dataLength * 8; position < 64; position++ {
			message.bits[position].seen = false
		}
	}
	rowsErr := rows.Err()
	_ = rows.Close()
	if rowsErr != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading session CAN frames: " + rowsErr.Error()})
		return
	}

	tx, err := a.db.Begin()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot begin exclusion write transaction: " + err.Error()})
		return
	}
	defer tx.Rollback()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	added, alreadyExcluded, activeBits, messagesWithActiveBits := 0, 0, 0, 0
	for key, message := range messages {
		messageHasActiveBit := false
		for startBit, bit := range message.bits {
			if !bit.seen || bit.changes == 0 {
				continue
			}
			activeBits++
			messageHasActiveBit = true
			result, err := tx.Exec(`
				INSERT INTO activity_background_noise
					(network_id, can_id, is_extended, start_bit, bit_length, byte_order, marked_at, source_session_id)
				VALUES (?, ?, ?, ?, 1, 'little_endian', ?, ?)
				ON CONFLICT(network_id, can_id, is_extended, start_bit, bit_length, byte_order) DO NOTHING
			`, networkID, key.canID, key.extended, startBit, now, request.SessionID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot save session-wide bit exclusion: " + err.Error()})
				return
			}
			n, err := result.RowsAffected()
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot count saved exclusions: " + err.Error()})
				return
			}
			if n > 0 {
				added++
			} else {
				alreadyExcluded++
			}
		}
		if messageHasActiveBit {
			messagesWithActiveBits++
		}
	}

	if err := tx.Commit(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot commit session-wide exclusions: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true,
		"messages_considered": len(messages),
		"messages_with_active_bits": messagesWithActiveBits,
		"active_bits_found": activeBits,
		"added": added,
		"already_excluded": alreadyExcluded,
		"unchanged_or_missing": 0,
		"raw_frames_retained": true,
	})
}


// handleResetActivityWindow snapshots the live session baseline and advances
// the display boundary. It never creates persistent noise exclusions.
func (a *App) handleResetActivityWindow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var request struct { SessionID int64 `json:"session_id"` }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.SessionID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide a valid session_id"})
		return
	}
	var networkID,startFrameID int64
	if err:=a.db.QueryRow("SELECT network_id,start_frame_id FROM activity_sessions WHERE id=? AND status='active'",request.SessionID).Scan(&networkID,&startFrameID);err!=nil{
		if err==sql.ErrNoRows{writeJSON(w,http.StatusConflict,map[string]string{"error":"Only the currently active session can be baselined"});return}
		writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify active session: "+err.Error()});return
	}
	var lastFrameID int64
	if err:=a.db.QueryRow("SELECT COALESCE(MAX(f.id),0) FROM can_frames f JOIN captures c ON c.id=f.capture_id WHERE c.network_id=?",networkID).Scan(&lastFrameID);err!=nil{
		writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot establish baseline boundary: "+err.Error()});return
	}
	type messageKey struct{canID int64;extended int}
	type bitSnapshot struct{seen bool;stable bool;value byte;samples int64}
	snapshot:=make(map[messageKey]*[64]bitSnapshot)
	rows,err:=a.db.Query("SELECT f.can_id,f.is_extended,f.dlc,f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id WHERE c.network_id=? AND f.id>=? AND f.id<=? AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id",networkID,startFrameID,lastFrameID)
	if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read baseline frames: "+err.Error()});return}
	for rows.Next(){
		var canID int64;var extended,dlc int;var data []byte
		if err:=rows.Scan(&canID,&extended,&dlc,&data);err!=nil{_ = rows.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read baseline frame: "+err.Error()});return}
		if dlc<0||dlc>8{continue};if len(data)>dlc{data=data[:dlc]};if len(data)>8{data=data[:8]}
		key:=messageKey{canID:canID,extended:extended};bits:=snapshot[key];if bits==nil{bits=&[64]bitSnapshot{};snapshot[key]=bits}
		for byteIndex,value:=range data{for bitIndex:=0;bitIndex<8;bitIndex++{
			pos:=byteIndex*8+bitIndex;current:=(value>>uint(bitIndex))&1;entry:=&bits[pos]
			if !entry.seen{entry.seen=true;entry.stable=true;entry.value=current}else if entry.value!=current{entry.stable=false}
			entry.samples++
		}}
	}
	rowsErr:=rows.Err();_ = rows.Close()
	if rowsErr!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading baseline frames: "+rowsErr.Error()});return}
	tx,err:=a.db.Begin()
	if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot begin baseline snapshot write: "+err.Error()});return}
	defer tx.Rollback()
	if _,err:=tx.Exec("DELETE FROM activity_baseline_bits WHERE session_id=?",request.SessionID);err!=nil{
		writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot replace previous baseline: "+err.Error()});return
	}
	stmt,err:=tx.Prepare("INSERT INTO activity_baseline_bits(session_id,can_id,is_extended,start_bit,baseline_value,is_stable,sample_count) VALUES(?,?,?,?,?,?,?)")
	if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot prepare baseline snapshot: "+err.Error()});return}
	baselineBits:=0
	for key,bits:=range snapshot{for bit,entry:=range bits{if !entry.seen{continue};baselineBits++
		if _,err:=stmt.Exec(request.SessionID,key.canID,key.extended,bit,int(entry.value),backgroundNoiseBoolInt(entry.stable),entry.samples);err!=nil{
			_ = stmt.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot save baseline bit: "+err.Error()});return
		}
	}}
	if err:=stmt.Close();err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish saving baseline: "+err.Error()});return}
	nextFrameID:=lastFrameID+1
	result,err:=tx.Exec("UPDATE activity_sessions SET activity_start_frame_id=? WHERE id=? AND status='active'",nextFrameID,request.SessionID)
	if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot save activity boundary: "+err.Error()});return}
	if affected,_:=result.RowsAffected();affected!=1{writeJSON(w,http.StatusConflict,map[string]string{"error":"The activity session ended before the baseline could be applied"});return}
	if err:=tx.Commit();err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot commit baseline snapshot: "+err.Error()});return}
	writeJSON(w,http.StatusOK,map[string]any{"ok":true,"session_id":request.SessionID,"baseline_messages":len(snapshot),"baseline_bits":baselineBits,"cleared_through_frame_id":lastFrameID,"next_frame_id":nextFrameID,"raw_frames_retained":true,"persistent_exclusions_unchanged":true})
}
