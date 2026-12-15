package main

import (
	"database/sql"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"time"
)

type rawActivityBit struct {
	StartBit    int `json:"start_bit"`
	BitLength   int `json:"bit_length"`
	ByteOrder   string `json:"byte_order"`
	Samples     int64 `json:"samples"`
	ZeroCount   int64 `json:"zero_count"`
	OneCount    int64 `json:"one_count"`
	Transitions int64 `json:"transitions"`
	BaselineChanged bool `json:"baseline_changed"`
	FirstValue  int `json:"first_value"`
	LastValue   int `json:"last_value"`
}

type rawActivityByte struct {
	Index        int `json:"index"`
	StartBit     int `json:"start_bit"`
	BitLength    int `json:"bit_length"`
	ByteOrder    string `json:"byte_order"`
	Samples      int64 `json:"samples"`
	UniqueValues int `json:"unique_values"`
	Changes      int64 `json:"changes"`
	FirstValue   int `json:"first_value"`
	LastValue    int `json:"last_value"`
	Minimum      int `json:"minimum"`
	Maximum      int `json:"maximum"`
	BaselineChanged bool `json:"baseline_changed"`
	Bits         []rawActivityBit `json:"bits"`
}

type rawActivityMessage struct {
	NetworkID int64 `json:"network_id"`
	CANID     int64 `json:"can_id"`
	CANIDHex  string `json:"can_id_hex"`
	Extended  bool `json:"extended"`
	Frames    int64 `json:"frames"`
	DLC       int `json:"dlc"`
	FirstSeen string `json:"first_seen"`
	LastSeen  string `json:"last_seen"`
	NewSinceBaseline bool `json:"new_since_baseline"`
	Bytes     []rawActivityByte `json:"bytes"`
}

type rawByteAccumulator struct {
	samples int64
	values map[byte]struct{}
	changes int64
	first byte
	last byte
	min byte
	max byte
	bits [8]rawBitAccumulator
	baselineChanged bool
}

type rawBitAccumulator struct {
	samples int64
	zeros int64
	ones int64
	transitions int64
	first byte
	last byte
	baselineChanged bool
}

type rawMessageAccumulator struct {
	item rawActivityMessage
	bytes map[int]*rawByteAccumulator
	triggered bool
}

type rawMessageKey struct { canID int64; extended bool }
type rawBaselineMessage struct { seen [64]bool; stable [64]bool; value [64]byte }

func readRawBaseline(db *sql.DB, sessionID int64) (map[rawMessageKey]*rawBaselineMessage, error) {
	rows, err := db.Query(`SELECT can_id,is_extended,start_bit,baseline_value,is_stable FROM activity_baseline_bits WHERE session_id=?`,sessionID)
	if err != nil { return nil,err }
	defer rows.Close()
	result:=make(map[rawMessageKey]*rawBaselineMessage)
	for rows.Next() {
		var canID int64; var extended,bit,value,stable int
		if err:=rows.Scan(&canID,&extended,&bit,&value,&stable);err!=nil{return nil,err}
		key:=rawMessageKey{canID:canID,extended:extended!=0}
		entry:=result[key];if entry==nil{entry=&rawBaselineMessage{};result[key]=entry}
		if bit>=0&&bit<64{entry.seen[bit]=true;entry.value[bit]=byte(value);entry.stable[bit]=stable!=0}
	}
	return result,rows.Err()
}

func (a *App) handleRawActivity(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	sessionID, err := strconv.ParseInt(r.URL.Query().Get("session_id"), 10, 64)
	if err != nil || sessionID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A valid session_id is required"})
		return
	}

	var session activitySession
	var endFrameID, activityStartFrameID int64
	err = a.db.QueryRow(`
		SELECT id, network_id, interface, capture_id_started, started_at,
		       COALESCE(ended_at, ''), start_frame_id, activity_start_frame_id,
		       COALESCE(end_frame_id, (SELECT COALESCE(MAX(id), 0) FROM can_frames)),
		       status
		FROM activity_sessions WHERE id = ?
	`, sessionID).Scan(&session.ID, &session.NetworkID, &session.Interface,
		&session.CaptureIDStart, &session.StartedAt, &session.EndedAt,
		&session.StartFrameID, &activityStartFrameID, &endFrameID, &session.Status)
	if err == nil {
		session.ActivityStartFrameID = activityStartFrameID
	}
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Activity session was not found"})
		return
	}
	if session.Status == "active" && a.capture != nil {
		if err := a.capture.waitForSavedFramesOnInterface(session.Interface, 150*time.Millisecond); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		if err := a.db.QueryRow(`SELECT COALESCE(MAX(f.id),0) FROM can_frames f JOIN captures c ON c.id=f.capture_id WHERE c.network_id=?`, session.NetworkID).Scan(&endFrameID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot establish live activity frame boundary: " + err.Error()})
			return
		}
	}
	baselineApplied:=activityStartFrameID>session.StartFrameID
	baseline:=make(map[rawMessageKey]*rawBaselineMessage)
	if baselineApplied { baseline,err=readRawBaseline(a.db,session.ID);if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read activity baseline: "+err.Error()});return} }
	if endFrameID < activityStartFrameID {
		writeJSON(w, http.StatusOK, map[string]any{
			"session": session, "messages": []rawActivityMessage{},
			"frame_count": 0, "observed_frame_count": 0, "next_frame_id": endFrameID, "baseline_applied": baselineApplied,
		})
		return
	}

	rows, err := a.db.Query(`
		SELECT f.can_id, f.is_extended, f.timestamp, f.dlc, f.data
		FROM can_frames f
		JOIN captures c ON c.id = f.capture_id
		WHERE c.network_id = ?
		  AND f.id >= ? AND f.id <= ?
		  AND f.is_remote = 0 AND f.is_error = 0
		ORDER BY f.id ASC
	`, session.NetworkID, activityStartFrameID, endFrameID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read raw CAN activity: " + err.Error()})
		return
	}
	defer rows.Close()

	type messageKey struct {
		canID int64
		extended bool
	}
	accumulators := make(map[messageKey]*rawMessageAccumulator)
	order := make([]messageKey, 0)
	var totalFrames int64

	for rows.Next() {
		var canID int64
		var extended int
		var timestamp string
		var dlc int
		var data []byte
		if err := rows.Scan(&canID, &extended, &timestamp, &dlc, &data); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read raw CAN frame: " + err.Error()})
			return
		}
		if dlc < 0 || dlc > 8 {
			continue
		}
		if len(data) > dlc {
			data = data[:dlc]
		}
		if len(data) > 8 {
			data = data[:8]
		}

		key := messageKey{canID: canID, extended: extended != 0}
		baseKey:=rawMessageKey{canID:canID,extended:extended!=0}
		base,existedAtBaseline:=baseline[baseKey]
		message := accumulators[key]
		if message == nil {
			message = &rawMessageAccumulator{
				item: rawActivityMessage{
					NetworkID: session.NetworkID, CANID: canID,
					CANIDHex: fmt.Sprintf("0x%X", canID), Extended: key.extended,
					FirstSeen: timestamp, NewSinceBaseline: baselineApplied&&!existedAtBaseline,
				},
				bytes: make(map[int]*rawByteAccumulator),
				triggered: !baselineApplied||!existedAtBaseline,
			}
			accumulators[key] = message
			order = append(order, key)
		}
		message.item.Frames++
		message.item.DLC = dlc
		message.item.LastSeen = timestamp
		totalFrames++

		for byteIndex, value := range data {
			acc := message.bytes[byteIndex]
			if acc == nil {
				acc = &rawByteAccumulator{
					values: make(map[byte]struct{}), first: value, last: value,
					min: value, max: value,
				}
				message.bytes[byteIndex] = acc
			}
			if acc.samples > 0 && acc.last != value {
				acc.changes++
			}
			if value < acc.min { acc.min = value }
			if value > acc.max { acc.max = value }
			acc.last = value
			acc.samples++
			acc.values[value] = struct{}{}

			for bitIndex := 0; bitIndex < 8; bitIndex++ {
				bit := (value >> uint(bitIndex)) & 1
				bitAcc := &acc.bits[bitIndex]
				if bit == 0 { bitAcc.zeros++ } else { bitAcc.ones++ }
				if bitAcc.samples == 0 {
					bitAcc.first = bit
				} else if bitAcc.last != bit {
					bitAcc.transitions++
				}
				bitAcc.last = bit
				bitAcc.samples++
				pos:=byteIndex*8+bitIndex
				if baselineApplied&&(base==nil||!base.seen[pos]||(base.stable[pos]&&base.value[pos]!=bit)){bitAcc.baselineChanged=true;acc.baselineChanged=true;message.triggered=true}
			}
		}
	}
	if err := rows.Err(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading raw CAN activity: " + err.Error()})
		return
	}

	messages := make([]rawActivityMessage, 0, len(order))
	var visibleFrames int64
	for _, key := range order {
		acc := accumulators[key]
		if baselineApplied&&!acc.triggered{continue}
		byteIndexes := make([]int, 0, len(acc.bytes))
		for index := range acc.bytes { byteIndexes = append(byteIndexes, index) }
		sort.Ints(byteIndexes)
		for _, index := range byteIndexes {
			byteAcc := acc.bytes[index]
			byteItem := rawActivityByte{
				Index: index, StartBit: index * 8, BitLength: 8,
				ByteOrder: "little_endian", Samples: byteAcc.samples,
				UniqueValues: len(byteAcc.values), Changes: byteAcc.changes,
				FirstValue: int(byteAcc.first), LastValue: int(byteAcc.last),
				Minimum: int(byteAcc.min), Maximum: int(byteAcc.max), BaselineChanged: byteAcc.baselineChanged,
			}
			for bitIndex, bitAcc := range byteAcc.bits {
				byteItem.Bits = append(byteItem.Bits, rawActivityBit{
					StartBit: index*8 + bitIndex, BitLength: 1,
					ByteOrder: "little_endian", Samples: bitAcc.samples,
					ZeroCount: bitAcc.zeros, OneCount: bitAcc.ones,
					Transitions: bitAcc.transitions, BaselineChanged: bitAcc.baselineChanged,
					FirstValue: int(bitAcc.first), LastValue: int(bitAcc.last),
				})
			}
			acc.item.Bytes = append(acc.item.Bytes, byteItem)
		}
		visibleFrames+=acc.item.Frames
		messages = append(messages, acc.item)
	}
	sort.Slice(messages, func(i, j int) bool {
		if messages[i].LastSeen != messages[j].LastSeen {
			return messages[i].LastSeen > messages[j].LastSeen
		}
		if messages[i].CANID == messages[j].CANID {
			return !messages[i].Extended && messages[j].Extended
		}
		return messages[i].CANID < messages[j].CANID
	})

	writeJSON(w, http.StatusOK, map[string]any{
		"session": session, "messages": messages, "frame_count": visibleFrames,
		"observed_frame_count": totalFrames, "next_frame_id": endFrameID, "measurement_only": true,
		"baseline_applied": baselineApplied,
	})
}
