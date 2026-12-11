package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestMigrationV14CreatesBackgroundNoiseTable(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "migration-v14.db")+"?_foreign_keys=on")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL)`); err != nil { t.Fatal(err) }
	if err := migrateToV14(db); err != nil { t.Fatalf("v14 migration failed: %v", err) }
	var version int
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil { t.Fatal(err) }
	if version != 14 { t.Fatalf("expected schema version 14, got %d", version) }
	if _, err := db.Exec(`INSERT INTO signal_activity_background_noise
		(network_id,can_id,is_extended,start_bit,bit_length,byte_order,marked_at,source_run_id,source_start_frame_id,source_end_frame_id)
		VALUES(1,291,0,0,1,'little_endian','now',1,10,20)`); err != nil { t.Fatalf("background-noise table unusable: %v", err) }
}

func TestBackgroundNoiseSessionStoresObservedCandidatesWithoutDeletingFrames(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "background-noise.db")+"?_foreign_keys=off&_busy_timeout=5000")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE signal_activity_background_noise (
			id INTEGER PRIMARY KEY AUTOINCREMENT, network_id INTEGER NOT NULL, can_id INTEGER NOT NULL,
			is_extended INTEGER NOT NULL, start_bit INTEGER NOT NULL, bit_length INTEGER NOT NULL,
			byte_order TEXT NOT NULL, marked_at TEXT NOT NULL, source_run_id INTEGER NOT NULL,
			source_start_frame_id INTEGER NOT NULL, source_end_frame_id INTEGER NOT NULL,
			UNIQUE(network_id,can_id,is_extended,start_bit,bit_length,byte_order));
		CREATE TABLE signal_analysis_runs (id INTEGER PRIMARY KEY, status TEXT NOT NULL);
		CREATE TABLE captures (id INTEGER PRIMARY KEY, network_id INTEGER);
		CREATE TABLE can_messages (id INTEGER PRIMARY KEY, network_id INTEGER, can_id INTEGER, is_extended INTEGER);
		CREATE TABLE signal_candidates (id INTEGER PRIMARY KEY, run_id INTEGER, message_id INTEGER, start_bit INTEGER, bit_length INTEGER, byte_order TEXT);
		CREATE TABLE can_frames (id INTEGER PRIMARY KEY, capture_id INTEGER, can_id INTEGER, is_extended INTEGER, is_remote INTEGER, is_error INTEGER, data BLOB);
		INSERT INTO signal_analysis_runs VALUES(1,'completed');
		INSERT INTO captures VALUES(1,7);
		INSERT INTO can_messages VALUES(1,7,291,0);
		INSERT INTO signal_candidates VALUES(1,1,1,0,1,'little_endian');
		INSERT INTO signal_candidates VALUES(2,1,1,1,1,'little_endian');
		INSERT INTO signal_candidates VALUES(3,1,1,2,1,'little_endian');
		INSERT INTO can_frames VALUES(9,1,291,0,0,0,X'00');
		INSERT INTO can_frames VALUES(11,1,291,0,0,0,X'05');
		INSERT INTO can_frames VALUES(15,1,291,0,0,0,X'07');
		INSERT INTO can_frames VALUES(18,1,291,0,0,0,X'05');
		INSERT INTO can_frames VALUES(21,1,291,0,0,0,X'05');
	`)
	if err != nil { t.Fatal(err) }
	app := &App{db:db}
	body,_ := json.Marshal(backgroundNoiseSessionRequest{RunID:1,StartFrameID:10,EndFrameID:20})
	req := httptest.NewRequest(http.MethodPost,"/api/signal-activity/background-noise",bytes.NewReader(body))
	rec := httptest.NewRecorder()
	app.handleSignalActivityBackgroundNoise(rec,req)
	if rec.Code != http.StatusOK { t.Fatalf("POST status=%d body=%s",rec.Code,rec.Body.String()) }
	var result struct { Added int `json:"added"`; Observed int `json:"observed"`; RawFramesRetained bool `json:"raw_frames_retained"` }
	if err:=json.Unmarshal(rec.Body.Bytes(),&result);err!=nil { t.Fatal(err) }
	if result.Added!=2 || result.Observed!=2 || !result.RawFramesRetained { t.Fatalf("only the two stable fields should be classified; unexpected result: %+v",result) }
	var frameCount, noiseCount int
	if err:=db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&frameCount);err!=nil {t.Fatal(err)}
	if err:=db.QueryRow(`SELECT COUNT(*) FROM signal_activity_background_noise`).Scan(&noiseCount);err!=nil {t.Fatal(err)}
	if frameCount!=5 || noiseCount!=2 { t.Fatalf("raw evidence changed or stable-field classification incorrect: frames=%d noise=%d",frameCount,noiseCount) }
		var markedBits string
		if err:=db.QueryRow(`SELECT group_concat(start_bit, ',') FROM (SELECT start_bit FROM signal_activity_background_noise ORDER BY start_bit)`).Scan(&markedBits);err!=nil { t.Fatal(err) }
		if markedBits!="0,2" { t.Fatalf("changing bit was incorrectly classified; marked start bits=%s",markedBits) }
	body,_ = json.Marshal(map[string]int64{"id":1})
	req=httptest.NewRequest(http.MethodDelete,"/api/signal-activity/background-noise",bytes.NewReader(body))
	rec=httptest.NewRecorder()
	app.handleSignalActivityBackgroundNoise(rec,req)
	if rec.Code!=http.StatusOK {t.Fatalf("DELETE status=%d body=%s",rec.Code,rec.Body.String())}
	if err:=db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&frameCount);err!=nil {t.Fatal(err)}
	if err:=db.QueryRow(`SELECT COUNT(*) FROM signal_activity_background_noise`).Scan(&noiseCount);err!=nil {t.Fatal(err)}
	if frameCount!=5 || noiseCount!=1 {t.Fatalf("restore altered raw evidence or failed to remove one classification: frames=%d noise=%d",frameCount,noiseCount)}
	body,_ = json.Marshal(map[string]bool{"all":true})
	req=httptest.NewRequest(http.MethodDelete,"/api/signal-activity/background-noise",bytes.NewReader(body))
	rec=httptest.NewRecorder()
	app.handleSignalActivityBackgroundNoise(rec,req)
	if rec.Code!=http.StatusOK {t.Fatalf("reset status=%d body=%s",rec.Code,rec.Body.String())}
	var resetResult struct { Reset bool `json:"reset"`; Restored int64 `json:"restored"`; RawFramesRetained bool `json:"raw_frames_retained"` }
	if err:=json.Unmarshal(rec.Body.Bytes(),&resetResult);err!=nil {t.Fatal(err)}
	if !resetResult.Reset || resetResult.Restored!=1 || !resetResult.RawFramesRetained {t.Fatalf("unexpected reset result: %+v",resetResult)}
	if err:=db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&frameCount);err!=nil {t.Fatal(err)}
	if err:=db.QueryRow(`SELECT COUNT(*) FROM signal_activity_background_noise`).Scan(&noiseCount);err!=nil {t.Fatal(err)}
	if frameCount!=5 || noiseCount!=0 {t.Fatalf("global reset altered raw evidence or left classifications: frames=%d noise=%d",frameCount,noiseCount)}
}
