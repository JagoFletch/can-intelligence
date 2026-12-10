package main

import (
	"database/sql"
	"net/http"
	"strings"
	"net/http/httptest"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func newTrainingTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if err := initialiseDatabase(db); err != nil {
		db.Close()
		t.Fatalf("initialise test database: %v", err)
	}
	_, err = db.Exec("INSERT INTO networks (name,interface,bitrate,description,created_at,network_type,network_key) VALUES ('Transit HS-CAN','can0',125000,'test','2026-12-02T10:00:00Z','physical','physical:hs-can:can0')")
	if err != nil {
		db.Close()
		t.Fatalf("insert network: %v", err)
	}
	_, err = db.Exec("INSERT INTO captures (started_at,interface,bitrate,mode,description,frame_count,network_id) VALUES ('2026-12-02T10:00:00Z','can0',125000,'listen-only','test',0,1)")
	if err != nil {
		db.Close()
		t.Fatalf("insert capture: %v", err)
	}
	_, err = db.Exec("INSERT INTO captures (started_at,interface,bitrate,mode,description,frame_count,network_id) VALUES ('2026-12-02T10:02:00Z','can0',125000,'listen-only','baseline fixture',0,1)")
	if err != nil {
		db.Close()
		t.Fatalf("insert baseline capture: %v", err)
	}
	sessionResult, err := db.Exec("INSERT INTO training_sessions (protocol,status,started_at,capture_id,network_id,interface,bitrate) VALUES ('vehicle_baseline','completed','2026-12-02T10:02:00Z',2,1,'can0',125000)")
	if err != nil {
		db.Close()
		t.Fatalf("insert baseline test session: %v", err)
	}
	baselineSessionID, err := sessionResult.LastInsertId()
	if err != nil {
		db.Close()
		t.Fatalf("read baseline test session ID: %v", err)
	}
	_, err = db.Exec("INSERT INTO vehicle_baselines (training_session_id,capture_id,network_id,interface,bitrate,started_at,completed_at,frame_count,distinct_can_ids) VALUES (?,2,1,'can0',125000,'2026-12-02T10:02:00Z','2026-12-02T10:03:00Z',100,42)", baselineSessionID)
	if err != nil {
		db.Close()
		t.Fatalf("insert saved test baseline: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestTrainingProtocolsHaveExplicitPhases(t *testing.T) {
  for key, protocol := range trainingProtocols {
    if protocol.Key != key { t.Errorf("%s protocol key = %q", key, protocol.Key) }
    wantPhases := 9
    if key == "ignition" || key == vehicleBaselineProtocolKey { wantPhases = 10 }
    if strings.Contains(key, "button") || strings.HasPrefix(key, "infotainment_") ||
      strings.HasPrefix(key, "speed_limiter") || strings.HasPrefix(key, "cruise_") {
      wantPhases = 5
    }
    if len(protocol.Phases) != wantPhases {
      t.Errorf("%s has %d phases, want %d", key, len(protocol.Phases), wantPhases)
    }
    seen := map[string]bool{}
    for _, phase := range protocol.Phases {
      if phase.Key == "" || phase.Label == "" || phase.Instruction == "" { t.Errorf("%s contains incomplete phase: %+v", key, phase) }
      if seen[phase.Key] { t.Errorf("%s contains duplicate phase key %q", key, phase.Key) }
      seen[phase.Key] = true
    }
    for i, phase := range protocol.Phases {
      if key == vehicleBaselineProtocolKey {
        if phase.Kind == "observe" && phase.DurationSeconds < 30 {
          t.Errorf("baseline observation %s is too short: %d seconds", phase.Key, phase.DurationSeconds)
        }
        if phase.Kind == "prepare" && phase.DurationSeconds != trainingActionDurationSeconds {
          t.Errorf("baseline action %s should be %d seconds", phase.Key, trainingActionDurationSeconds)
        }
      } else {
        if phase.Kind == "observe" && phase.DurationSeconds != trainingObservationDurationSeconds {
          t.Errorf("%s phase %d should be an %d-second observation: %+v", key, i+1, trainingObservationDurationSeconds, phase)
        }
        if phase.Kind == "prepare" && phase.DurationSeconds != trainingActionDurationSeconds {
          t.Errorf("%s phase %d should be a %d-second action prompt: %+v", key, i+1, trainingActionDurationSeconds, phase)
        }
      }
    }
  }
  required := []string{
    "clutch", "passenger_window_up", "passenger_window_down", "driver_window_up_short", "driver_window_down_short",
    "driver_window_up_long", "driver_window_down_long", "gear_1", "gear_2", "gear_3", "gear_4", "gear_5",
    "gear_6", "gear_reverse", "driver_door", "passenger_door", "sliding_door", "front_doors_lock",
    "all_doors_lock", "lock_button", "unlock_button", "infotainment_left", "infotainment_right",
    "infotainment_up", "infotainment_down", "infotainment_ok", "speed_limiter", "speed_limiter_plus",
    "speed_limiter_minus", "cruise_control", "cruise_set_plus", "cruise_set_minus", "cruise_resume", "cruise_cancel",
  }
  for _, key := range required {
    if _, ok := trainingProtocols[key]; !ok { t.Errorf("missing training protocol %q", key) }
  }
  for _, key := range []string{"lock_button", "unlock_button", "infotainment_left", "infotainment_right", "infotainment_up", "infotainment_down", "infotainment_ok", "speed_limiter", "speed_limiter_plus", "speed_limiter_minus", "cruise_control", "cruise_set_plus", "cruise_set_minus", "cruise_resume", "cruise_cancel"} {
    if got := len(trainingProtocols[key].Phases); got != 5 { t.Errorf("%s has %d phases, want 5", key, got) }
  }
  for _, key := range []string{"driver_door", "passenger_door", "sliding_door", "front_doors_lock", "all_doors_lock"} {
    if got := len(trainingProtocols[key].Phases); got != 9 { t.Errorf("%s has %d phases, want 9", key, got) }
  }
}

func TestIgnitionProtocolSeparatesPositionsAndReturnTransition(t *testing.T) {
	protocol := trainingProtocols["ignition"]
	want := []string{"ignition_position_0_baseline", "ignition_to_position_1", "ignition_position_1", "ignition_to_position_2", "ignition_position_2", "ignition_return_to_position_1", "ignition_position_1_transition", "ignition_position_1_settled", "ignition_return_to_position_0", "ignition_position_0_returned"}
	if len(protocol.Phases) != len(want) { t.Fatalf("ignition has %d phases, want %d", len(protocol.Phases), len(want)) }
	for i, key := range want { if protocol.Phases[i].Key != key { t.Errorf("phase %d key=%q, want %q", i+1, protocol.Phases[i].Key, key) } }
}

func TestGearTrainingRequiresVerifiedClutchSignal(t *testing.T) {
	db := newTrainingTestDB(t)
	for _, protocol := range []string{"gear_1", "gear_2", "gear_3", "gear_4", "gear_5", "gear_6", "gear_reverse"} {
		if _, err := createTrainingSession(db, protocol, 1); err == nil { t.Errorf("%s training was allowed without verified clutch identification", protocol) }
	}
	if err := trainingPrerequisiteError("clutch"); err != nil { t.Fatalf("clutch training unexpectedly blocked: %v", err) }
}

func TestTrainingStartHandlerRejectsGearBeforeStartingCapture(t *testing.T) {
	db := newTrainingTestDB(t)
	app := &App{db: db, capture: &CaptureManager{}, training: NewTrainingManager(db, nil)}
	request := httptest.NewRequest(http.MethodPost, "/api/training/start", strings.NewReader(`{"protocol":"gear_1","bitrate":125000}`))
	recorder := httptest.NewRecorder()
	app.handleTrainingStart(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("gear training HTTP status=%d, want %d; body=%s", recorder.Code, http.StatusForbidden, recorder.Body.String())
	}
}

func TestVehicleBaselineCannotBeSavedBeforeEveryPhase(t *testing.T) {
	db := newTrainingTestDB(t)
	_, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:01Z','can0',291,1,X'01')")
	if err != nil {
		t.Fatal(err)
	}
	sessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL",
		time.Now().Add(-2*time.Minute).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
		t.Fatal(err)
	}
	if err := finishTrainingSession(db, sessionID, "completed", ""); err == nil {
		t.Fatal("incomplete vehicle baseline was accepted")
	}
	var status string
	if err := db.QueryRow("SELECT status FROM training_sessions WHERE id=?", sessionID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("incomplete baseline status=%q, want running", status)
	}
	var saved int
	if err := db.QueryRow("SELECT COUNT(*) FROM vehicle_baselines WHERE training_session_id=?", sessionID).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved != 0 {
		t.Fatalf("incomplete baseline records saved=%d, want 0", saved)
	}
}

func TestVehicleBaselineSavesOnlyAfterEveryTimedPhase(t *testing.T) {
	db := newTrainingTestDB(t)
	_, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:01Z','can0',291,1,X'01')")
	if err != nil {
		t.Fatal(err)
	}
	sessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	// Frames already present before the training boundary must not be counted
	// as baseline evidence on the continuous receiver.
	_, err = db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:02Z','can0',292,1,X'02')")
	if err != nil {
		t.Fatal(err)
	}
	definition := trainingProtocols[vehicleBaselineProtocolKey]
	for i := 0; i < len(definition.Phases)-1; i++ {
		phase := definition.Phases[i]
		started := time.Now().Add(-time.Duration(phase.DurationSeconds+1) * time.Second).UTC().Format(time.RFC3339Nano)
		if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", started, sessionID); err != nil {
			t.Fatal(err)
		}
		if err := advanceTrainingPhase(db, sessionID); err != nil {
			t.Fatalf("advance after baseline phase %d: %v", i+1, err)
		}
	}
	last := definition.Phases[len(definition.Phases)-1]
	started := time.Now().Add(-time.Duration(last.DurationSeconds+1) * time.Second).UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", started, sessionID); err != nil {
		t.Fatal(err)
	}
	if err := finishTrainingSession(db, sessionID, "completed", ""); err != nil {
		t.Fatalf("complete fully recorded baseline: %v", err)
	}
	var saved, frames, ids int
	if err := db.QueryRow("SELECT COUNT(*),COALESCE(MAX(frame_count),0),COALESCE(MAX(distinct_can_ids),0) FROM vehicle_baselines WHERE training_session_id=?", sessionID).Scan(&saved, &frames, &ids); err != nil {
		t.Fatal(err)
	}
	if saved != 1 || frames != 1 || ids != 1 {
		t.Fatalf("saved=%d frames=%d distinct IDs=%d, want 1, 1, 1", saved, frames, ids)
	}
}

func TestTrainingSessionStoresPhaseBoundaries(t *testing.T) {
	db := newTrainingTestDB(t)
	_, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:01Z','can0',291,1,X'01')")
	if err != nil {
		t.Fatal(err)
	}
	sessionID, err := createTrainingSession(db, "brake", 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:02Z','can0',291,1,X'02')")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-20*time.Second).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
		t.Fatal(err)
	}
	if err := advanceTrainingPhase(db, sessionID); err != nil {
		t.Fatalf("advance to pressed phase: %v", err)
	}
	var firstStart, firstEnd int64
	var firstKey string
	if err := db.QueryRow("SELECT phase_key,start_frame_id,end_frame_id FROM training_phases WHERE training_session_id=? AND sequence=1", sessionID).Scan(&firstKey, &firstStart, &firstEnd); err != nil {
		t.Fatal(err)
	}
	if firstKey != "brake_baseline" || firstStart != 1 || firstEnd != 2 {
		t.Fatalf("unexpected baseline boundary: key=%s start=%d end=%d", firstKey, firstStart, firstEnd)
	}
	_, err = db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:03Z','can0',291,1,X'03')")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-20*time.Second).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
		t.Fatal(err)
	}
	if err := advanceTrainingPhase(db, sessionID); err != nil {
		t.Fatalf("advance to release phase: %v", err)
	}
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-20*time.Second).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
		t.Fatal(err)
	}
	if err := finishTrainingSession(db, sessionID, "completed", ""); err != nil {
		t.Fatalf("finish training: %v", err)
	}
	var status string
	if err := db.QueryRow("SELECT status FROM training_sessions WHERE id=?", sessionID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "completed" {
		t.Fatalf("status=%q, want completed", status)
	}
	var phaseCount, confirmedCount int
	if err := db.QueryRow("SELECT COUNT(*),SUM(CASE WHEN confirmed_at IS NOT NULL THEN 1 ELSE 0 END) FROM training_phases WHERE training_session_id=?", sessionID).Scan(&phaseCount, &confirmedCount); err != nil {
		t.Fatal(err)
	}
	if phaseCount != 3 || confirmedCount != 3 {
		t.Fatalf("phase count=%d confirmed=%d, want 3 and 3", phaseCount, confirmedCount)
	}
	manager := &TrainingManager{db: db}
	statusResult, err := manager.Status()
	if err != nil {
		t.Fatalf("load training results: %v", err)
	}
	if statusResult.FramesSaved != 2 || statusResult.DistinctCANIDs != 1 {
		t.Fatalf("session evidence frames=%d distinct IDs=%d, want 2 and 1", statusResult.FramesSaved, statusResult.DistinctCANIDs)
	}
	if len(statusResult.Phases) != 3 || statusResult.Phases[0].FramesSaved != 1 ||
		statusResult.Phases[1].FramesSaved != 1 || statusResult.Phases[2].FramesSaved != 0 {
		t.Fatalf("unexpected per-phase evidence: %+v", statusResult.Phases)
	}
	if len(statusResult.Phases[0].CANIDs) != 1 || statusResult.Phases[0].CANIDs[0] != "0x123" {
		t.Fatalf("unexpected phase CAN IDs: %+v", statusResult.Phases[0].CANIDs)
	}
	if len(statusResult.Phases[0].Messages) != 1 ||
		statusResult.Phases[0].Messages[0].FramesSaved != 1 ||
		statusResult.Phases[0].Messages[0].DistinctPayloads != 1 {
		t.Fatalf("unexpected per-message payload summary: %+v", statusResult.Phases[0].Messages)
	}
}

func TestTrainingRejectsPrematurePhaseAdvance(t *testing.T) {
	db := newTrainingTestDB(t)
	sessionID, err := createTrainingSession(db, "brake", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := advanceTrainingPhase(db, sessionID); err == nil {
		t.Fatal("premature phase advance was accepted")
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM training_phases WHERE training_session_id=?", sessionID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("phase count=%d after rejected advance, want 1", count)
	}
	if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-20*time.Second).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
		t.Fatal(err)
	}
	if err := advanceTrainingPhase(db, sessionID); err != nil {
		t.Fatalf("advance after required duration: %v", err)
	}
}

func TestTrainingRejectsPrematureCompletion(t *testing.T) {
	db := newTrainingTestDB(t)
	sessionID, err := createTrainingSession(db, "brake", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := finishTrainingSession(db, sessionID, "completed", ""); err == nil {
		t.Fatal("premature training completion was accepted")
	}
	var status string
	if err := db.QueryRow("SELECT status FROM training_sessions WHERE id=?", sessionID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("session status=%q after rejected completion, want running", status)
	}
}

func TestTrainingSchemaAllowsFutureProtocolNames(t *testing.T) {
	db := newTrainingTestDB(t)
	_, err := db.Exec(`INSERT INTO training_sessions
		(protocol,status,started_at,capture_id,network_id,interface,bitrate)
		VALUES ('future_protocol','completed','2026-12-02T10:00:00Z',1,1,'can0',125000)`)
	if err != nil {
		t.Fatalf("schema still rejects a new training protocol: %v", err)
	}
	var violations int
	if err := db.QueryRow("SELECT COUNT(*) FROM pragma_foreign_key_check").Scan(&violations); err != nil {
		t.Fatal(err)
	}
	if violations != 0 {
		t.Fatalf("foreign key violations after protocol insert: %d", violations)
	}
}

func TestTrainingRecoveryMarksRunningSessionsInterrupted(t *testing.T) {
	db := newTrainingTestDB(t)
	sessionID, err := createTrainingSession(db, "ignition", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := recoverInterruptedTrainingSessions(db); err != nil {
		t.Fatal(err)
	}
	var status, reason string
	if err := db.QueryRow("SELECT status,error FROM training_sessions WHERE id=?", sessionID).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "interrupted" || reason == "" {
		t.Fatalf("recovered status=%q reason=%q", status, reason)
	}
	var ended int
	if err := db.QueryRow("SELECT COUNT(*) FROM training_phases WHERE training_session_id=? AND ended_at IS NOT NULL", sessionID).Scan(&ended); err != nil {
		t.Fatal(err)
	}
	if ended != 1 {
		t.Fatalf("ended phases=%d, want 1", ended)
	}
	if err := recoverInterruptedTrainingSessions(db); err != nil {
		t.Fatalf("repeated recovery: %v", err)
	}
}

func TestTrainingHandlersRequireExpectedMethods(t *testing.T) {
	app := &App{}
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    int
	}{
		{"status", app.handleTrainingStatus, http.StatusOK},
		{"start", app.handleTrainingStart, http.StatusMethodNotAllowed},
		{"advance", app.handleTrainingAdvance, http.StatusMethodNotAllowed},
		{"finish", app.handleTrainingFinish, http.StatusMethodNotAllowed},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/", nil)
			test.handler(recorder, request)
			if recorder.Code != test.want {
				t.Fatalf("status=%d, want %d", recorder.Code, test.want)
			}
		})
	}
}
