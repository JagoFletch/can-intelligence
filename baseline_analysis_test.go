package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBaselineReferenceStateMappingIsConservative(t *testing.T) {
	tests := []struct { protocol, phase, want string; ok bool }{
		{"brake", "brake_baseline", "position_2", true},
		{"driver_door", "driver_door_baseline", "position_0", true},
		{"hazards", "hazards_action_repeat_1", "position_0", true},
		{"driver_window_up_short", "driver_window_up_short_observed_repeat_1", "position_2", true},
		{"gear_1", "gear_1_baseline", "position_0", true},
		{"gear_1", "gear_1_observed_repeat_1", "position_2", true},
		{"ignition", "ignition_position_1_transition", "transition", true},
		{"ignition", "ignition_to_position_2", "", false},
		{"clutch", "clutch_baseline", "", false},
		{"front_doors_lock", "front_doors_lock_baseline", "", false},
	}
	for _, test := range tests {
		got, ok := baselineReferenceState(test.protocol, test.phase)
		if got != test.want || ok != test.ok { t.Errorf("%s/%s => %q,%v; want %q,%v", test.protocol, test.phase, got, ok, test.want, test.ok) }
	}
}

func TestBaselineComparisonComparesHistoricalPayloadsWithoutFiltering(t *testing.T) {
	db := newTrainingTestDB(t)
	baselineSessionID := int64(1)
	basePayloads := [][]byte{{0x01, 0x02}, {0x01, 0x03}, {0x01, 0x02}, {0x01, 0x03}}
	var baseIDs []int64
	for _, payload := range basePayloads {
		result, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (2,'2026-12-02T10:02:01Z','can0',291,2,?)", payload)
		if err != nil { t.Fatal(err) }
		id, _ := result.LastInsertId()
		baseIDs = append(baseIDs, id)
	}
	basePhases := []struct { key, label, start, end string; first, last int64 }{
		{"baseline_position_0_initial", "Position 0 initial", "2026-12-02T10:02:00Z", "2026-12-02T10:02:30Z", 0, baseIDs[0]},
		{"baseline_position_0_returned", "Position 0 returned", "2026-12-02T10:03:00Z", "2026-12-02T10:03:30Z", baseIDs[0], baseIDs[1]},
		{"baseline_position_2_settled", "Position II settled", "2026-12-02T10:04:00Z", "2026-12-02T10:04:30Z", baseIDs[1], baseIDs[3]},
	}
	for i, phase := range basePhases {
		_, err := db.Exec("INSERT INTO training_phases (training_session_id,sequence,phase_key,label,instruction,started_at,ended_at,start_frame_id,end_frame_id) VALUES (?,?,?,?,'test',?,?,?,?)",
			baselineSessionID, i+1, phase.key, phase.label, phase.start, phase.end, phase.first, phase.last)
		if err != nil { t.Fatal(err) }
	}
	sessionResult, err := db.Exec("INSERT INTO training_sessions (protocol,status,started_at,ended_at,capture_id,network_id,interface,bitrate) VALUES ('brake','completed','2026-12-02T11:00:00Z','2026-12-02T11:01:00Z',1,1,'can0',125000)")
	if err != nil { t.Fatal(err) }
	sessionID, _ := sessionResult.LastInsertId()
	var testIDs []int64
	for _, payload := range [][]byte{{0x01, 0x02}, {0x01, 0x04}} {
		result, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T11:00:10Z','can0',291,2,?)", payload)
		if err != nil { t.Fatal(err) }
		id, _ := result.LastInsertId()
		testIDs = append(testIDs, id)
	}
	_, err = db.Exec("INSERT INTO training_phases (training_session_id,sequence,phase_key,label,instruction,started_at,ended_at,start_frame_id,end_frame_id) VALUES (?,1,'brake_baseline','Brake released','test','2026-12-02T11:00:00Z','2026-12-02T11:00:08Z',?,?)",
		sessionID, baseIDs[3], testIDs[1])
	if err != nil { t.Fatal(err) }

	report, err := buildBaselineComparisonReport(db)
	if err != nil { t.Fatal(err) }
	if report.Baseline == nil || len(report.Sessions) != 1 || len(report.Sessions[0].Phases) != 1 { t.Fatalf("unexpected report: %+v", report) }
	phase := report.Sessions[0].Phases[0]
	if phase.ComparisonStatus != "matched" || phase.ReferenceState != "position_2" { t.Fatalf("status=%q reference=%q", phase.ComparisonStatus, phase.ReferenceState) }
	if len(phase.Messages) != 1 { t.Fatalf("got %d message summaries", len(phase.Messages)) }
	message := phase.Messages[0]
	if !message.TestSeen || !message.ReferenceSeen || message.SharedPayloads != 1 || message.NewPayloads != 1 { t.Fatalf("unexpected comparison: %+v", message) }
	if message.TestFrames != 2 || message.ReferenceFrames != 2 || message.TestDistinctPayloads != 2 { t.Fatalf("unexpected totals: %+v", message) }
	var frameCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM can_frames WHERE capture_id IN (1,2)").Scan(&frameCount); err != nil { t.Fatal(err) }
	if frameCount != 6 { t.Fatalf("comparison changed stored frames: got %d, want 6", frameCount) }

	recorder := httptest.NewRecorder()
	app := &App{db: db}
	app.handleBaselineAnalysis(recorder, httptest.NewRequest(http.MethodGet, "/api/analysis/baseline", nil))
	if recorder.Code != http.StatusOK { t.Fatalf("HTTP %d: %s", recorder.Code, recorder.Body.String()) }
	var decoded baselineComparisonReport
	if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil { t.Fatal(err) }
	if len(decoded.Sessions) != 1 { t.Fatalf("JSON sessions=%d, want 1", len(decoded.Sessions)) }
}
