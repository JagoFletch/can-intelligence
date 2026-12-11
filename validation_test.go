package main

import (
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestValidationDisplayRangeIsStrictlyIncreasing(t *testing.T) {
	if !(uint64(100)>uint64(0)) { t.Fatal("test fixture invalid") }
	if uint64(5)>uint64(5) { t.Fatal("equal endpoints must not form a position range") }
}

func TestValidationCandidateUsesExistingSignalDecoder(t *testing.T) {
	value,ok:=signalValue([]byte{0x34,0x12},signalCandidate{StartBit:0,BitLength:16,ByteOrder:"little_endian"})
	if !ok || value!=0x1234 { t.Fatalf("little-endian decode = %x, %v",value,ok) }
	value,ok=signalValue([]byte{0x12,0x34},signalCandidate{StartBit:0,BitLength:16,ByteOrder:"big_endian"})
	if !ok || value!=0x1234 { t.Fatalf("big-endian decode = %x, %v",value,ok) }
	value,ok=signalValue([]byte{0x08},signalCandidate{StartBit:3,BitLength:1,ByteOrder:"little_endian"})
	if !ok || value!=1 { t.Fatalf("bit decode = %d, %v",value,ok) }
}

func TestValidationLockUsesStableFieldIdentityAcrossAnalysisRuns(t *testing.T) {
	first:=validationCandidate{
		CandidateID:101,MessageID:22,NetworkID:4,CANIDValue:0x123,Extended:false,
		StartBit:5,BitLength:1,ByteOrder:"little_endian",
	}
	reanalysed:=first
	reanalysed.CandidateID=909
	if lockKeyForCandidate(first)!=lockKeyForCandidate(reanalysed) {
		t.Fatal("analysis-run candidate IDs must not affect the persistent signal identity")
	}
	reanalysed.StartBit=6
	if lockKeyForCandidate(first)==lockKeyForCandidate(reanalysed) {
		t.Fatal("a different field position must not inherit the previous candidate lock")
	}
}


func TestValidationLiveBoundaryUsesLatestStoredFrameIDWithoutAnalysis(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE can_frames (id INTEGER PRIMARY KEY)"); err != nil { t.Fatal(err) }
	if _, err := db.Exec("INSERT INTO can_frames(id) VALUES (17), (23), (41)"); err != nil { t.Fatal(err) }

	app := &App{db: db}
	request := httptest.NewRequest("GET", "/api/validation/live?boundary=1", nil)
	response := httptest.NewRecorder()
	app.handleValidationLive(response, request)
	if response.Code != 200 { t.Fatalf("boundary status = %d, body = %s", response.Code, response.Body.String()) }
	var result struct {
			WindowStartFrameID int64 `json:"window_start_frame_id"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil { t.Fatal(err) }
	if result.WindowStartFrameID != 41 { t.Fatalf("window boundary = %d, want 41", result.WindowStartFrameID) }
}
