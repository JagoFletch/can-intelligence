package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type manualFieldDiscovery struct {
	ID int64 `json:"id"`
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	Name string `json:"name"`
	Category string `json:"category"`
	Description string `json:"description"`
	SignalType string `json:"signal_type"`
	Signed bool `json:"signed"`
	ValueMap map[string]string `json:"value_map"`
	Scale float64 `json:"scale"`
	Offset float64 `json:"offset"`
	Unit string `json:"unit"`
	Minimum *float64 `json:"minimum,omitempty"`
	Maximum *float64 `json:"maximum,omitempty"`
	Confidence float64 `json:"confidence"`
	Status string `json:"status"`
	SourceSessionID int64 `json:"source_session_id"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

type saveManualFieldDiscoveryRequest struct {
	SessionID int64 `json:"session_id"`
	NetworkID int64 `json:"network_id"`
	CANID int64 `json:"can_id"`
	Extended bool `json:"extended"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	Name string `json:"name"`
	Category string `json:"category"`
	Description string `json:"description"`
	SignalType string `json:"signal_type"`
	Signed bool `json:"signed"`
	ValueMap map[string]string `json:"value_map"`
	Scale float64 `json:"scale"`
	Offset float64 `json:"offset"`
	Unit string `json:"unit"`
	Minimum *float64 `json:"minimum"`
	Maximum *float64 `json:"maximum"`
	Confidence float64 `json:"confidence"`
	Status string `json:"status"`
}

func extractLittleEndianRaw(data []byte, startBit, bitLength int) (uint64, bool) {
	if startBit < 0 || bitLength < 1 || bitLength > 64 || startBit+bitLength > len(data)*8 { return 0, false }
	var value uint64
	for bit := 0; bit < bitLength; bit++ {
		source := startBit + bit
		if (data[source/8] & (1 << uint(source%8))) != 0 { value |= uint64(1) << uint(bit) }
	}
	return value, true
}

func signedSignalValue(raw uint64, bitLength int) int64 {
	if bitLength >= 64 { return int64(raw) }
	sign := uint64(1) << uint(bitLength-1)
	if raw&sign != 0 { raw |= ^((uint64(1) << uint(bitLength)) - 1) }
	return int64(raw)
}

func (a *App) handleManualFieldDiscoveries(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`SELECT id,network_id,can_id,is_extended,start_bit,bit_length,byte_order,
			name,category,description,signal_type,signed,value_map,scale,offset,unit,minimum,maximum,
			confidence,status,source_session_id,created_at,updated_at
			FROM manual_field_discoveries ORDER BY category,name,id`)
		if err != nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read signal definitions: "+err.Error()}); return }
		defer rows.Close()
		items:=make([]manualFieldDiscovery,0)
		for rows.Next() {
			var item manualFieldDiscovery
			var extended,signed int
			var valueMap string
			if err:=rows.Scan(&item.ID,&item.NetworkID,&item.CANID,&extended,&item.StartBit,&item.BitLength,
				&item.ByteOrder,&item.Name,&item.Category,&item.Description,&item.SignalType,&signed,&valueMap,
				&item.Scale,&item.Offset,&item.Unit,&item.Minimum,&item.Maximum,&item.Confidence,&item.Status,
				&item.SourceSessionID,&item.CreatedAt,&item.UpdatedAt);err!=nil {
				writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read signal definition: "+err.Error()});return
			}
			item.Extended=extended!=0;item.Signed=signed!=0
			item.ValueMap=map[string]string{}
			if err:=json.Unmarshal([]byte(valueMap),&item.ValueMap);err!=nil { item.ValueMap=map[string]string{} }
			items=append(items,item)
		}
		if err:=rows.Err();err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading signal definitions: "+err.Error()});return }
		writeJSON(w,http.StatusOK,map[string]any{"discoveries":items,"count":len(items)})
	case http.MethodPost:
		var request saveManualFieldDiscoveryRequest
		if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,16384)).Decode(&request);err!=nil {
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid signal definition"});return
		}
		request.Name=strings.TrimSpace(request.Name);request.Category=strings.TrimSpace(request.Category)
		request.Description=strings.TrimSpace(request.Description);request.Unit=strings.TrimSpace(request.Unit)
		request.SignalType=strings.ToLower(strings.TrimSpace(request.SignalType))
		if request.SignalType=="" { if request.BitLength==1 { request.SignalType="boolean" } else { request.SignalType="unsigned" } }
		if request.Status=="" { request.Status="provisional" }
		if request.Scale==0 { request.Scale=1 }
		if request.SignalType=="signed" { request.Signed=true }
		validType:=request.SignalType=="boolean"||request.SignalType=="unsigned"||request.SignalType=="signed"||request.SignalType=="enum"
		if request.SessionID<=0||request.NetworkID<=0||request.CANID<0||request.CANID>0x1fffffff||
			request.StartBit<0||request.BitLength<1||request.BitLength>64||request.StartBit+request.BitLength>64||
			request.ByteOrder!="little_endian"||!validType||(request.SignalType=="boolean"&&request.BitLength!=1)||
			request.Name==""||len(request.Name)>120||request.Category==""||len(request.Category)>80||
			len(request.Description)>500||len(request.Unit)>32||request.Scale==0||request.Confidence<0||request.Confidence>1||
			(request.Status!="provisional"&&request.Status!="confirmed")||
			(request.Minimum!=nil&&request.Maximum!=nil&&*request.Minimum>*request.Maximum) {
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Provide a valid signal name, type, bit range and category"});return
		}
		if request.ValueMap==nil { request.ValueMap=map[string]string{} }
		if len(request.ValueMap)>128 || (request.SignalType=="enum"&&len(request.ValueMap)==0) {
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Enumerated signals require value labels (maximum 128)"});return
		}
		for key,label:=range request.ValueMap {
			validKey:=false
			if request.Signed { _,parseErr:=strconv.ParseInt(key,10,64);validKey=parseErr==nil } else { _,parseErr:=strconv.ParseUint(key,10,64);validKey=parseErr==nil }
			if !validKey||len(key)>24||strings.TrimSpace(label)==""||len(label)>100 {
				writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Value labels require numeric keys and labels of 1–100 characters"});return
			}
		}
		valueMapJSON,err:=json.Marshal(request.ValueMap)
		if err!=nil { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid value labels"});return }
		var networkID,startFrameID,endFrameID int64
		var sessionStatus string
		err=a.db.QueryRow(`SELECT network_id,start_frame_id,COALESCE(end_frame_id,0),status FROM activity_sessions WHERE id=?`,request.SessionID).
			Scan(&networkID,&startFrameID,&endFrameID,&sessionStatus)
		if err==sql.ErrNoRows { writeJSON(w,http.StatusNotFound,map[string]string{"error":"Activity session was not found"});return }
		if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify activity session: "+err.Error()});return }
		if sessionStatus!="completed"&&sessionStatus!="interrupted" { writeJSON(w,http.StatusConflict,map[string]string{"error":"End the activity session before registering a signal"});return }
		if networkID!=request.NetworkID { writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Selected signal does not belong to this session's network"});return }
		rows,err:=a.db.Query(`SELECT f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id
			WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id>=? AND f.id<=?
			AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id`,request.NetworkID,request.CANID,
			backgroundNoiseBoolInt(request.Extended),startFrameID,endFrameID)
		if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify signal evidence: "+err.Error()});return }
		samples,changes:=0,0
		var last uint64
		for rows.Next() {
			var data []byte
			if err:=rows.Scan(&data);err!=nil { _=rows.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read signal evidence: "+err.Error()});return }
			value,ok:=extractLittleEndianRaw(data,request.StartBit,request.BitLength);if !ok { continue }
			if samples>0&&value!=last { changes++ };last=value;samples++
		}
		if err:=rows.Err();err!=nil { _=rows.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish checking signal evidence: "+err.Error()});return }
		_ = rows.Close()
		if samples<2||changes==0 { writeJSON(w,http.StatusConflict,map[string]any{"error":"This signal did not change in the selected session; only observed active signals can be registered","samples":samples,"changes":changes});return }
		now:=time.Now().UTC().Format(time.RFC3339Nano)
		_,err=a.db.Exec(`INSERT INTO manual_field_discoveries
			(network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,description,source_session_id,
			 created_at,updated_at,signal_type,signed,value_map,scale,offset,unit,minimum,maximum,confidence,status)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
			ON CONFLICT(network_id,can_id,is_extended,start_bit,bit_length,byte_order) DO UPDATE SET
			 name=excluded.name,category=excluded.category,description=excluded.description,source_session_id=excluded.source_session_id,
			 updated_at=excluded.updated_at,signal_type=excluded.signal_type,signed=excluded.signed,value_map=excluded.value_map,
			 scale=excluded.scale,offset=excluded.offset,unit=excluded.unit,minimum=excluded.minimum,maximum=excluded.maximum,
			 confidence=excluded.confidence,status=excluded.status`,
			request.NetworkID,request.CANID,backgroundNoiseBoolInt(request.Extended),request.StartBit,request.BitLength,
			request.ByteOrder,request.Name,request.Category,request.Description,request.SessionID,now,now,
			request.SignalType,backgroundNoiseBoolInt(request.Signed),string(valueMapJSON),request.Scale,request.Offset,
			request.Unit,request.Minimum,request.Maximum,request.Confidence,request.Status)
		if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot save signal definition: "+err.Error()});return }
		writeJSON(w,http.StatusOK,map[string]any{"ok":true,"samples":samples,"changes":changes})
	case http.MethodDelete:
		var request struct { ID int64 `json:"id"` }
		if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&request);err!=nil||request.ID<=0 {
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Provide one valid signal definition id"});return
		}
		result,err:=a.db.Exec(`DELETE FROM manual_field_discoveries WHERE id=?`,request.ID)
		if err!=nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot remove signal definition: "+err.Error()});return }
		affected,_:=result.RowsAffected();if affected==0 { writeJSON(w,http.StatusNotFound,map[string]string{"error":"Signal definition was not found"});return }
		writeJSON(w,http.StatusOK,map[string]any{"ok":true,"removed":true})
	default:
		w.Header().Set("Allow","GET, POST, DELETE")
		writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"GET, POST or DELETE required"})
	}
}

