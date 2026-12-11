package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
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
}

func (a *App) handleManualFieldDiscoveries(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`SELECT id, network_id, can_id, is_extended, start_bit, bit_length,
			byte_order, name, category, description, source_session_id, created_at, updated_at
			FROM manual_field_discoveries ORDER BY category, name, id`)
		if err != nil { writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read field discoveries: "+err.Error()}); return }
		defer rows.Close()
		items:=make([]manualFieldDiscovery,0)
		for rows.Next(){
			var item manualFieldDiscovery; var extended int
			if err:=rows.Scan(&item.ID,&item.NetworkID,&item.CANID,&extended,&item.StartBit,&item.BitLength,
				&item.ByteOrder,&item.Name,&item.Category,&item.Description,&item.SourceSessionID,&item.CreatedAt,&item.UpdatedAt);err!=nil{
				writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read field discovery: "+err.Error()});return
			}
			item.Extended=extended!=0;items=append(items,item)
		}
		if err:=rows.Err();err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish reading field discoveries: "+err.Error()});return}
		writeJSON(w,http.StatusOK,map[string]any{"discoveries":items,"count":len(items)})
	case http.MethodPost:
		var request saveManualFieldDiscoveryRequest
		if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,8192)).Decode(&request);err!=nil{
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid field discovery"});return
		}
		request.Name=strings.TrimSpace(request.Name);request.Category=strings.TrimSpace(request.Category);request.Description=strings.TrimSpace(request.Description)
		if request.SessionID<=0||request.NetworkID<=0||request.CANID<0||request.CANID>0x1fffffff||
			request.StartBit<0||request.StartBit>=64||(request.BitLength!=1&&request.BitLength!=8)||
			(request.BitLength==8&&request.StartBit%8!=0)||request.ByteOrder!="little_endian"||
			request.Name==""||len(request.Name)>120||request.Category==""||len(request.Category)>80||len(request.Description)>500{
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Select a valid bit or byte and provide a name and category"});return
		}
		var networkID,startFrameID,endFrameID int64;var status string
		err:=a.db.QueryRow(`SELECT network_id,start_frame_id,COALESCE(end_frame_id,0),status FROM activity_sessions WHERE id=?`,request.SessionID).
			Scan(&networkID,&startFrameID,&endFrameID,&status)
		if err==sql.ErrNoRows{writeJSON(w,http.StatusNotFound,map[string]string{"error":"Activity session was not found"});return}
		if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify activity session: "+err.Error()});return}
		if status!="completed"&&status!="interrupted"{writeJSON(w,http.StatusConflict,map[string]string{"error":"End the activity session before registering a field discovery"});return}
		if networkID!=request.NetworkID{writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Selected field does not belong to this session's network"});return}
		rows,err:=a.db.Query(`SELECT f.data FROM can_frames f JOIN captures c ON c.id=f.capture_id
			WHERE c.network_id=? AND f.can_id=? AND f.is_extended=? AND f.id>=? AND f.id<=?
			AND f.is_remote=0 AND f.is_error=0 ORDER BY f.id`,request.NetworkID,request.CANID,
			backgroundNoiseBoolInt(request.Extended),startFrameID,endFrameID)
		if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot verify field evidence: "+err.Error()});return}
		samples,changes,last:=0,0,0
		for rows.Next(){
			var data []byte
			if err:=rows.Scan(&data);err!=nil{_ = rows.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot read field evidence: "+err.Error()});return}
			index:=request.StartBit/8;if index>=len(data){continue}
			value:=int(data[index]);if request.BitLength==1{value=(value>>uint(request.StartBit%8))&1}
			if samples>0&&value!=last{changes++};last=value;samples++
		}
		if err:=rows.Err();err!=nil{_ = rows.Close();writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot finish checking field evidence: "+err.Error()});return}
		_ = rows.Close()
		if samples<2||changes==0{writeJSON(w,http.StatusConflict,map[string]any{"error":"This field did not change in the selected session; only observed active fields can be registered","samples":samples,"changes":changes});return}
		now:=time.Now().UTC().Format(time.RFC3339Nano)
		_,err=a.db.Exec(`INSERT INTO manual_field_discoveries
			(network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,description,source_session_id,created_at,updated_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
			ON CONFLICT(network_id,can_id,is_extended,start_bit,bit_length,byte_order) DO UPDATE SET
			name=excluded.name,category=excluded.category,description=excluded.description,
			source_session_id=excluded.source_session_id,updated_at=excluded.updated_at`,
			request.NetworkID,request.CANID,backgroundNoiseBoolInt(request.Extended),request.StartBit,request.BitLength,
			request.ByteOrder,request.Name,request.Category,request.Description,request.SessionID,now,now)
		if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot save field discovery: "+err.Error()});return}
		var item manualFieldDiscovery;var extended int
		err=a.db.QueryRow(`SELECT id,network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,description,
			source_session_id,created_at,updated_at FROM manual_field_discoveries
			WHERE network_id=? AND can_id=? AND is_extended=? AND start_bit=? AND bit_length=? AND byte_order=?`,
			request.NetworkID,request.CANID,backgroundNoiseBoolInt(request.Extended),request.StartBit,request.BitLength,request.ByteOrder).
			Scan(&item.ID,&item.NetworkID,&item.CANID,&extended,&item.StartBit,&item.BitLength,&item.ByteOrder,
				&item.Name,&item.Category,&item.Description,&item.SourceSessionID,&item.CreatedAt,&item.UpdatedAt)
		if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Field discovery saved but could not be read back: "+err.Error()});return}
		item.Extended=extended!=0
		writeJSON(w,http.StatusOK,map[string]any{"ok":true,"discovery":item,"samples":samples,"changes":changes})
	case http.MethodDelete:
		var request struct{ID int64 `json:"id"`}
		if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,4096)).Decode(&request);err!=nil||request.ID<=0{
			writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Provide one valid field discovery id"});return
		}
		result,err:=a.db.Exec(`DELETE FROM manual_field_discoveries WHERE id=?`,request.ID)
		if err!=nil{writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Cannot remove field discovery: "+err.Error()});return}
		affected,_:=result.RowsAffected();if affected==0{writeJSON(w,http.StatusNotFound,map[string]string{"error":"Field discovery was not found"});return}
		writeJSON(w,http.StatusOK,map[string]any{"ok":true,"removed":true})
	default:
		w.Header().Set("Allow","GET, POST, DELETE");writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"GET, POST or DELETE required"})
	}
}
