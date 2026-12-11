package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type validationLockEvidence struct {
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	MinimumValue uint64 `json:"minimum_value"`
	MaximumValue uint64 `json:"maximum_value"`
	Unit string `json:"unit"`
	UserConfirmed bool `json:"user_confirmed"`
}

type validationCandidate struct {
	CandidateID int64 `json:"candidate_id"`
	MessageID int64 `json:"message_id"`
	NetworkID int64 `json:"network_id"`
	CANIDValue int64 `json:"-"`
	Extended bool `json:"-"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	MinimumValue uint64 `json:"minimum_value"`
	MaximumValue uint64 `json:"maximum_value"`
	Confidence float64 `json:"confidence"`
	SampleCount int64 `json:"sample_count"`
	UniqueValues int `json:"unique_values"`
	LockedLabel string `json:"locked_label,omitempty"`
	DisplayType string `json:"display_type,omitempty"`
	DisplayMinimum uint64 `json:"display_minimum"`
	DisplayMaximum uint64 `json:"display_maximum"`
	Unit string `json:"unit,omitempty"`
	LockedAt string `json:"locked_at,omitempty"`
}

type validationFrame struct {
	ID int64
	Timestamp string
	NetworkID int64
	CANID int64
	Extended bool
	Remote bool
	Error bool
	Data []byte
}

type validationUpdate struct {
	CandidateID int64 `json:"candidate_id"`
	Value uint64 `json:"value"`
	FrameID int64 `json:"frame_id"`
	Timestamp string `json:"timestamp"`
}

type validationCandidateKey struct {
	NetworkID int64
	CANID int64
	Extended bool
}

type validationLockKey struct {
	MessageID int64
	NetworkID int64
	CANID int64
	Extended bool
	StartBit int
	BitLength int
	ByteOrder string
}

func lockKeyForCandidate(candidate validationCandidate) validationLockKey {
	return validationLockKey{
		MessageID:candidate.MessageID, NetworkID:candidate.NetworkID,
		CANID:candidate.CANIDValue, Extended:candidate.Extended,
		StartBit:candidate.StartBit, BitLength:candidate.BitLength, ByteOrder:candidate.ByteOrder,
	}
}

func lockKeyForEvidence(messageID int64, evidence validationLockEvidence) validationLockKey {
	return validationLockKey{
		MessageID:messageID, NetworkID:evidence.NetworkID, CANID:evidence.CANID,
		Extended:evidence.Extended, StartBit:evidence.StartBit,
		BitLength:evidence.BitLength, ByteOrder:evidence.ByteOrder,
	}
}

func latestFieldInterpretation(tx *sql.Tx, key validationLockKey) (sql.NullInt64, string, error) {
	rows, err := tx.Query(`SELECT id, COALESCE(category,''), COALESCE(evidence,'')
		FROM interpretations WHERE entity_type='signal_field' AND entity_id=? ORDER BY id DESC`, key.MessageID)
	if err != nil { return sql.NullInt64{}, "", err }
	defer rows.Close()
	for rows.Next() {
		var id int64
		var category, raw string
		if err:=rows.Scan(&id,&category,&raw);err!=nil { return sql.NullInt64{},"",err }
		var evidence validationLockEvidence
		if json.Unmarshal([]byte(raw),&evidence)!=nil { continue }
		if lockKeyForEvidence(key.MessageID,evidence)==key {
			return sql.NullInt64{Int64:id,Valid:true},category,rows.Err()
		}
	}
	return sql.NullInt64{},"",rows.Err()
}

func (a *App) handleValidationLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error":"GET required"})
		return
	}

	// Test windows use the database frame sequence rather than wall-clock time.
	// This remains reliable when the Pi is offline or its clock is adjusted.
	if r.URL.Query().Get("boundary") == "1" {
		var frameID int64
		if err := a.db.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM can_frames`).Scan(&frameID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot establish test-window boundary: "+err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"window_start_frame_id":frameID})
		return
	}
	afterID := int64(0)
	if raw := r.URL.Query().Get("after_id"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error":"after_id must be a non-negative frame ID"})
			return
		}
		afterID = parsed
	}
	clientRunID:=int64(0)
	if raw:=r.URL.Query().Get("run_id");raw!="" {
		parsed,err:=strconv.ParseInt(raw,10,64)
		if err!=nil || parsed<0 { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"run_id must be a non-negative analysis ID"}); return }
		clientRunID=parsed
	}

	var runID int64
	if err := a.db.QueryRow(`SELECT id FROM signal_analysis_runs WHERE status='completed' ORDER BY id DESC LIMIT 1`).Scan(&runID); err != nil {
		if err == sql.ErrNoRows {
			writeJSON(w, http.StatusOK, map[string]any{"candidates":[]validationCandidate{}, "updates":[]validationUpdate{}, "next_frame_id":afterID, "analysis_run_id":0, "note":"Complete signal analysis before validating candidates."})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot identify completed signal analysis: "+err.Error()})
		return
	}

	seedFrames:=afterID==0 || clientRunID!=runID
	candidates := make([]validationCandidate, 0)
	candidateByMessage := make(map[validationCandidateKey][]validationCandidate)
	rows, err := a.db.Query(`
		SELECT sc.id, sc.message_id, COALESCE(m.network_id,0), m.can_id, m.is_extended,
		       sc.start_bit, sc.bit_length, sc.byte_order, sc.minimum_value,
		       sc.maximum_value, sc.confidence, sc.sample_count, sc.unique_values
		FROM signal_candidates sc
		JOIN can_messages m ON m.id=sc.message_id
		WHERE sc.run_id=?
		ORDER BY sc.confidence DESC, sc.id
		LIMIT 1000
	`, runID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error":"Cannot read signal candidates: "+err.Error()})
		return
	}
	for rows.Next() {
		var item validationCandidate
		var networkID, canID int64
		var extended int
		if err := rows.Scan(&item.CandidateID,&item.MessageID,&networkID,&canID,&extended,
			&item.StartBit,&item.BitLength,&item.ByteOrder,&item.MinimumValue,
			&item.MaximumValue,&item.Confidence,&item.SampleCount,&item.UniqueValues); err != nil {
			_ = rows.Close()
			writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read candidate metadata: "+err.Error()})
			return
		}
		item.NetworkID=networkID
		item.CANIDValue=canID
		item.Extended=extended!=0
		item.CANID=fmt.Sprintf("0x%X",canID)
		item.Format="Standard"
		if extended!=0 { item.Format="Extended" }
		item.DisplayMinimum=item.MinimumValue
		item.DisplayMaximum=item.MaximumValue
		key:=validationCandidateKey{NetworkID:networkID,CANID:canID,Extended:extended!=0}
		candidateByMessage[key]=append(candidateByMessage[key],item)
		candidates=append(candidates,item)
	}
	if err:=rows.Err();err!=nil { _=rows.Close(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading candidates: "+err.Error()}); return }
	_ = rows.Close()

	lockRows, err := a.db.Query(`
		SELECT i.entity_id, COALESCE(i.interpretation,''), COALESCE(i.category,''), COALESCE(i.evidence,''), COALESCE(i.created_at,'')
		FROM interpretations i
		WHERE i.entity_type='signal_field'
		ORDER BY i.id ASC
	`)
	if err != nil {
		writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read confirmed interpretations: "+err.Error()})
		return
	}
	lockByField:=make(map[validationLockKey]struct{label,displayType,unit,at string; minimum,maximum uint64})
	for lockRows.Next() {
		var messageID int64
		var label,displayType,evidenceJSON,createdAt string
		if err:=lockRows.Scan(&messageID,&label,&displayType,&evidenceJSON,&createdAt);err!=nil {
			_ = lockRows.Close(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read confirmation: "+err.Error()}); return
		}
		var evidence validationLockEvidence
		if json.Unmarshal([]byte(evidenceJSON),&evidence)!=nil || !evidence.UserConfirmed { continue }
		key:=lockKeyForEvidence(messageID,evidence)
		if displayType=="unlocked" { delete(lockByField,key); continue }
		lockByField[key]=struct{label,displayType,unit,at string; minimum,maximum uint64}{
			label,displayType,evidence.Unit,createdAt,evidence.MinimumValue,evidence.MaximumValue,
		}
	}
	if err:=lockRows.Err();err!=nil { _=lockRows.Close(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading confirmations: "+err.Error()}); return }
	_ = lockRows.Close()
	for i:=range candidates {
		if lock,ok:=lockByField[lockKeyForCandidate(candidates[i])];ok {
			candidates[i].LockedLabel=lock.label
			candidates[i].DisplayType=lock.displayType
			candidates[i].Unit=lock.unit
			candidates[i].LockedAt=lock.at
			candidates[i].DisplayMinimum=lock.minimum
			candidates[i].DisplayMaximum=lock.maximum
		}
	}
	query:=`SELECT f.id,f.timestamp,COALESCE(c.network_id,0),f.can_id,f.is_extended,
		f.is_remote,f.is_error,f.data
		FROM can_frames f LEFT JOIN captures c ON c.id=f.capture_id `
	frames:=make([]validationFrame,0)
	nextID:=afterID
	if seedFrames {
		// Establish a live-only cursor; historical frames must never appear as live values.
		if err:=a.db.QueryRow(`SELECT COALESCE(MAX(id),0) FROM can_frames`).Scan(&nextID);err!=nil {
			writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot establish live validation cursor: "+err.Error()}); return
		}
	} else {
		frameRows,queryErr:=a.db.Query(query+`WHERE f.id>? ORDER BY f.id ASC LIMIT 1000`,afterID)
		if queryErr!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read live validation frames: "+queryErr.Error()}); return }
		for frameRows.Next() {
			var frame validationFrame
			var extended,remote,errorFrame int
			if err:=frameRows.Scan(&frame.ID,&frame.Timestamp,&frame.NetworkID,&frame.CANID,&extended,&remote,&errorFrame,&frame.Data);err!=nil {
				_ = frameRows.Close(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read validation frame: "+err.Error()}); return
			}
			frame.Extended=extended!=0; frame.Remote=remote!=0; frame.Error=errorFrame!=0
			frames=append(frames,frame)
		}
		if err:=frameRows.Err();err!=nil { _=frameRows.Close(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading validation frames: "+err.Error()}); return }
		_ = frameRows.Close()
	}

	updates:=make([]validationUpdate,0)
	for _,frame:=range frames {
		if frame.ID>nextID { nextID=frame.ID }
		if frame.Remote || frame.Error { continue }
		key:=validationCandidateKey{NetworkID:frame.NetworkID,CANID:frame.CANID,Extended:frame.Extended}
		for _,candidate:=range candidateByMessage[key] {
			value,ok:=signalValue(frame.Data,signalCandidate{
				StartBit:candidate.StartBit,BitLength:candidate.BitLength,ByteOrder:candidate.ByteOrder,
			})
			if ok {
				updates=append(updates,validationUpdate{CandidateID:candidate.CandidateID,Value:value,FrameID:frame.ID,Timestamp:frame.Timestamp})
			}
		}
	}
	response:=map[string]any{"updates":updates,"next_frame_id":nextID,"analysis_run_id":runID,"server_time":time.Now().UTC().Format(time.RFC3339Nano)}
	if seedFrames { response["candidates"]=candidates }
	writeJSON(w,http.StatusOK,response)
}

type validationLockRequest struct {
	CandidateID int64 `json:"candidate_id"`
	Label string `json:"label"`
	DisplayType string `json:"display_type"`
	MinimumValue uint64 `json:"minimum_value"`
	MaximumValue uint64 `json:"maximum_value"`
	Unit string `json:"unit"`
}

func (a *App) handleValidationLock(w http.ResponseWriter,r *http.Request) {
	if r.Method!=http.MethodPost { writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"POST required"}); return }
	var request validationLockRequest
	if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,8192)).Decode(&request);err!=nil {
		writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid confirmation request"}); return
	}
	request.Label=strings.TrimSpace(request.Label)
	request.Unit=strings.TrimSpace(request.Unit)
	if request.CandidateID<=0 || request.Label=="" || len(request.Label)>80 || len(request.Unit)>16 {
		writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Candidate, a label (1–80 characters) and a unit (up to 16 characters) are required"}); return
	}
	if request.DisplayType!="binary" && request.DisplayType!="position" && request.DisplayType!="multistate" {
		writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Display type must be binary, position or multistate"}); return
	}
	var runID int64
	if err:=a.db.QueryRow(`SELECT id FROM signal_analysis_runs WHERE status='completed' ORDER BY id DESC LIMIT 1`).Scan(&runID);err!=nil {
		writeJSON(w,http.StatusConflict,map[string]string{"error":"No completed signal analysis is available"}); return
	}
	var messageID, networkID, canID int64
	var extended, bitLength, startBit int
	var byteOrder string
	err:=a.db.QueryRow(`SELECT sc.message_id,COALESCE(m.network_id,0),m.can_id,m.is_extended,
		sc.start_bit,sc.bit_length,sc.byte_order
		FROM signal_candidates sc JOIN can_messages m ON m.id=sc.message_id
		WHERE sc.id=? AND sc.run_id=?`,request.CandidateID,runID).Scan(
		&messageID,&networkID,&canID,&extended,&startBit,&bitLength,&byteOrder)
	if err==sql.ErrNoRows { writeJSON(w,http.StatusNotFound,map[string]string{"error":"Candidate is not part of the latest completed analysis"}); return }
	if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify candidate: "+err.Error()}); return }
	switch request.DisplayType {
	case "binary":
		if bitLength!=1 { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Binary indicators require a one-bit candidate"}); return }
	case "position":
		if request.MaximumValue<=request.MinimumValue { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Position display requires a maximum greater than the minimum"}); return }
	case "multistate":
		if bitLength<2 { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Multi-state display requires a multi-bit candidate"}); return }
	}
	evidence,err:=json.Marshal(validationLockEvidence{
		NetworkID:networkID,CANID:canID,Extended:extended!=0,StartBit:startBit,
		BitLength:bitLength,ByteOrder:byteOrder,MinimumValue:request.MinimumValue,
		MaximumValue:request.MaximumValue,Unit:request.Unit,UserConfirmed:true,
	})
	if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot encode confirmation"}); return }
	tx,err:=a.db.Begin()
	if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot begin confirmation"}); return }
	key:=validationLockKey{MessageID:messageID,NetworkID:networkID,CANID:canID,Extended:extended!=0,StartBit:startBit,BitLength:bitLength,ByteOrder:byteOrder}
	previousID,_,lookupErr:=latestFieldInterpretation(tx,key)
	if lookupErr!=nil { _=tx.Rollback(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot find previous confirmation: "+lookupErr.Error()}); return }
	_,err=tx.Exec(`INSERT INTO interpretations(entity_type,entity_id,interpretation,category,confidence,evidence,created_at,supersedes_id)
		VALUES('signal_field',?,?,?,1,?,?,?)`,messageID,request.Label,request.DisplayType,string(evidence),time.Now().UTC().Format(time.RFC3339Nano),previousID)
	if err!=nil { _=tx.Rollback(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot save confirmation: "+err.Error()}); return }
	if err:=tx.Commit();err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot commit confirmation: "+err.Error()}); return }
	writeJSON(w,http.StatusOK,map[string]any{"success":true,"candidate_id":request.CandidateID,"label":request.Label,"display_type":request.DisplayType})
}

func (a *App) handleValidationUnlock(w http.ResponseWriter,r *http.Request) {
	if r.Method!=http.MethodPost { writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"POST required"}); return }
	var request struct { CandidateID int64 `json:"candidate_id"` }
	if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&request);err!=nil || request.CandidateID<=0 {
		writeJSON(w,http.StatusBadRequest,map[string]string{"error":"A valid candidate_id is required"}); return
	}
	var runID int64
	if err:=a.db.QueryRow(`SELECT id FROM signal_analysis_runs WHERE status='completed' ORDER BY id DESC LIMIT 1`).Scan(&runID);err!=nil {
		writeJSON(w,http.StatusConflict,map[string]string{"error":"No completed signal analysis is available"}); return
	}
	var key validationLockKey
	err:=a.db.QueryRow(`SELECT sc.message_id,COALESCE(m.network_id,0),m.can_id,m.is_extended,
		sc.start_bit,sc.bit_length,sc.byte_order
		FROM signal_candidates sc JOIN can_messages m ON m.id=sc.message_id
		WHERE sc.id=? AND sc.run_id=?`,request.CandidateID,runID).Scan(
		&key.MessageID,&key.NetworkID,&key.CANID,&key.Extended,&key.StartBit,&key.BitLength,&key.ByteOrder)
	if err==sql.ErrNoRows { writeJSON(w,http.StatusNotFound,map[string]string{"error":"Candidate is not part of the latest completed analysis"}); return }
	if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify candidate: "+err.Error()}); return }
	tx,err:=a.db.Begin()
	if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot begin unlock"}); return }
	previousID,category,lookupErr:=latestFieldInterpretation(tx,key)
	if lookupErr!=nil { _=tx.Rollback(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot find saved interpretation: "+lookupErr.Error()}); return }
	if !previousID.Valid || category=="unlocked" {
		_ = tx.Rollback()
		writeJSON(w,http.StatusNotFound,map[string]string{"error":"No active confirmation exists for this signal field"})
		return
	}
	evidence,_:=json.Marshal(validationLockEvidence{
		NetworkID:key.NetworkID,CANID:key.CANID,Extended:key.Extended,StartBit:key.StartBit,
		BitLength:key.BitLength,ByteOrder:key.ByteOrder,UserConfirmed:true,
	})
	_,err=tx.Exec(`INSERT INTO interpretations(entity_type,entity_id,interpretation,category,confidence,evidence,created_at,supersedes_id)
		VALUES('signal_field',?,'User removed the confirmation lock','unlocked',0,?,?,?)`,
		key.MessageID,string(evidence),time.Now().UTC().Format(time.RFC3339Nano),previousID)
	if err!=nil { _=tx.Rollback(); writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot record unlock: "+err.Error()}); return }
	if err:=tx.Commit();err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot commit unlock: "+err.Error()}); return }
	writeJSON(w,http.StatusOK,map[string]any{"success":true,"candidate_id":request.CandidateID,"unlocked":true})
}
