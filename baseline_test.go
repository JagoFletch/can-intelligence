package main

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func removeTestVehicleBaseline(t *testing.T, db interface {
	Exec(string, ...any) (sql.Result, error)
}) {
	t.Helper()
	if _, err := db.Exec("DELETE FROM vehicle_baselines"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM training_sessions WHERE protocol = 'vehicle_baseline'"); err != nil {
		t.Fatal(err)
	}
}

func TestVehicleBaselineIsMandatoryBeforeOtherTraining(t *testing.T) {
	db := newTrainingTestDB(t)
	removeTestVehicleBaseline(t, db)
	if _, err := createTrainingSession(db, "brake", 1); err == nil || !strings.Contains(err.Error(), "vehicle background baseline") {
		t.Fatalf("non-baseline test error = %v, want mandatory-baseline rejection", err)
	}
	if _, err := createTrainingSession(db, vehicleBaselineProtocolKey, 1); err != nil {
		t.Fatalf("baseline itself should be allowed: %v", err)
	}
}

func TestTrainingStartHandlerRejectsOtherTestsBeforeBaselineWithoutStartingCapture(t *testing.T) {
	db := newTrainingTestDB(t)
	removeTestVehicleBaseline(t, db)
	app := &App{db: db, capture: &CaptureManager{}, training: NewTrainingManager(db, nil)}
	request := httptest.NewRequest(http.MethodPost, "/api/training/start", strings.NewReader(`{"protocol":"brake","bitrate":125000}`))
	recorder := httptest.NewRecorder()
	app.handleTrainingStart(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("HTTP status = %d, want %d; body=%s", recorder.Code, http.StatusForbidden, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "baseline") {
		t.Fatalf("response does not explain baseline requirement: %s", recorder.Body.String())
	}
}

func TestCompletedBaselineIsSavedAndUnlocksOtherTests(t *testing.T) {
	db := newTrainingTestDB(t)
	removeTestVehicleBaseline(t, db)
	_, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:01Z','can0',291,1,X'01')")
	if err != nil {
		t.Fatal(err)
	}
	sessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	// The continuous receiver's frames before this boundary are background
	// traffic, not part of the baseline exercise.
	_, err = db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (1,'2026-12-02T10:00:02Z','can0',292,1,X'02')")
	if err != nil {
		t.Fatal(err)
	}
	protocol := trainingProtocols[vehicleBaselineProtocolKey]
	for i, phase := range protocol.Phases {
		if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-time.Duration(phase.DurationSeconds+1)*time.Second).UTC().Format(time.RFC3339Nano), sessionID); err != nil {
			t.Fatal(err)
		}
		if i < len(protocol.Phases)-1 {
			if err := advanceTrainingPhase(db, sessionID); err != nil {
				t.Fatalf("advance baseline phase %d (%s): %v", i+1, phase.Key, err)
			}
		}
	}
	if err := finishTrainingSession(db, sessionID, "completed", ""); err != nil {
		t.Fatalf("finish baseline: %v", err)
	}
	recorded, err := vehicleBaselineRecorded(db)
	if err != nil || !recorded {
		t.Fatalf("baseline recorded=%v err=%v, want true", recorded, err)
	}
	var count, frames, ids int
	if err := db.QueryRow("SELECT COUNT(*),MAX(frame_count),MAX(distinct_can_ids) FROM vehicle_baselines").Scan(&count, &frames, &ids); err != nil {
		t.Fatal(err)
	}
	if count != 1 || frames != 1 || ids != 1 {
		t.Fatalf("saved baseline count=%d frames=%d IDs=%d, want 1/1/1", count, frames, ids)
	}
	if _, err := createTrainingSession(db, "brake", 2); err != nil {
		t.Fatalf("other test remained locked after saved baseline: %v", err)
	}
}

func TestAbortedOrEmptyBaselineDoesNotUnlockOtherTests(t *testing.T) {
	db := newTrainingTestDB(t)
	removeTestVehicleBaseline(t, db)
	sessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := finishTrainingSession(db, sessionID, "aborted", ""); err != nil {
		t.Fatal(err)
	}
	if recorded, err := vehicleBaselineRecorded(db); err != nil || recorded {
		t.Fatalf("aborted baseline recorded=%v err=%v, want false", recorded, err)
	}
	if _, err := createTrainingSession(db, "brake", 1); err == nil {
		t.Fatal("other test started after an aborted baseline")
	}

	emptySessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 2)
	if err != nil {
		t.Fatal(err)
	}
	protocol := trainingProtocols[vehicleBaselineProtocolKey]
	for i, phase := range protocol.Phases {
		if _, err := db.Exec("UPDATE training_phases SET started_at=? WHERE training_session_id=? AND ended_at IS NULL", time.Now().Add(-time.Duration(phase.DurationSeconds+1)*time.Second).UTC().Format(time.RFC3339Nano), emptySessionID); err != nil {
			t.Fatal(err)
		}
		if i < len(protocol.Phases)-1 {
			if err := advanceTrainingPhase(db, emptySessionID); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := finishTrainingSession(db, emptySessionID, "completed", ""); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.QueryRow("SELECT status FROM training_sessions WHERE id=?", emptySessionID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "failed" {
		t.Fatalf("empty baseline status=%q, want failed", status)
	}
	if recorded, err := vehicleBaselineRecorded(db); err != nil || recorded {
		t.Fatalf("empty baseline recorded=%v err=%v, want false", recorded, err)
	}
}
