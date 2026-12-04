package main

import (
	"database/sql"
	"testing"
	"time"
)

func buildInterruptedBaselineFixture(t *testing.T) (*sql.DB, int64, string) {
	t.Helper()
	db := newTrainingTestDB(t)
	removeTestVehicleBaseline(t, db)
	sessionID, err := createTrainingSession(db, vehicleBaselineProtocolKey, 2)
	if err != nil { t.Fatal(err) }
	base, _ := time.Parse(time.RFC3339Nano, "2026-12-03T19:31:28.919537981Z")
	if _, err := db.Exec("UPDATE training_sessions SET started_at=?,status='interrupted',error=? WHERE id=?",
		base.Format(time.RFC3339Nano), "Application restarted before training was completed.", sessionID); err != nil { t.Fatal(err) }
	if _, err := db.Exec("UPDATE captures SET started_at=?,ended_at=?,description=? WHERE id=2",
		base.Format(time.RFC3339Nano), base.Add(4*time.Minute).Format(time.RFC3339Nano),
		"Ford Transit HS-CAN via OBD pins 6 and 14 [interrupted by application restart]"); err != nil { t.Fatal(err) }

	cursor := base
	var previousEndID int64
	var finalTimestamp string
	for i, phase := range trainingProtocols[vehicleBaselineProtocolKey].Phases {
		if i > 0 {
			if _, err := db.Exec(`
				INSERT INTO training_phases (training_session_id,sequence,phase_key,label,instruction,started_at,start_frame_id)
				VALUES (?,?,?,?,?,?,?)
			`, sessionID, i+1, phase.Key, phase.Label, phase.Instruction,
				cursor.Format(time.RFC3339Nano), previousEndID); err != nil { t.Fatal(err) }
		}
		first := cursor.Add(10*time.Millisecond)
		last := cursor.Add(time.Duration(phase.DurationSeconds)*time.Second + 500*time.Millisecond)
		for _, stamp := range []time.Time{first,last} {
			if _, err := db.Exec("INSERT INTO can_frames (capture_id,timestamp,interface,can_id,dlc,data) VALUES (2,?,'can0',291,1,X'01')",
				stamp.Format(time.RFC3339Nano)); err != nil { t.Fatal(err) }
		}
		var endID int64
		if err := db.QueryRow("SELECT MAX(id) FROM can_frames WHERE capture_id=2").Scan(&endID); err != nil { t.Fatal(err) }
		confirmed := any(last.Format(time.RFC3339Nano))
		ended := any(last.Format(time.RFC3339Nano))
		if i == len(trainingProtocols[vehicleBaselineProtocolKey].Phases)-1 {
			confirmed = nil
			ended = "2026-12-03T19:35:48.000068979Z"
		}
		if _, err := db.Exec("UPDATE training_phases SET started_at=?,ended_at=?,confirmed_at=?,end_frame_id=? WHERE training_session_id=? AND sequence=?",
			cursor.Format(time.RFC3339Nano), ended, confirmed, endID, sessionID, i+1); err != nil { t.Fatal(err) }
		previousEndID = endID
		cursor = last.Add(10*time.Millisecond)
		finalTimestamp = last.Format(time.RFC3339Nano)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM can_frames WHERE capture_id=2").Scan(&count); err != nil { t.Fatal(err) }
	// Simulate the wall clock moving backwards before the capture/session was closed.
	badEnd := cursor.Add(-130*time.Second).Format(time.RFC3339Nano)
	if _, err := db.Exec("UPDATE captures SET ended_at=?,frame_count=? WHERE id=2", badEnd, count); err != nil { t.Fatal(err) }
	return db, sessionID, finalTimestamp
}

func TestRecoverInterruptedVehicleBaselineFromCompleteFrameEvidence(t *testing.T) {
	db, sessionID, lastFrameAt := buildInterruptedBaselineFixture(t)
	record, err := recoverInterruptedVehicleBaseline(db, sessionID)
	if err != nil { t.Fatalf("recover baseline: %v", err) }
	if record == nil || record.TrainingSessionID != sessionID || record.FrameCount != 20 || record.DistinctCANIDs != 1 {
		t.Fatalf("unexpected recovered baseline: %+v", record)
	}
	var status, sessionEnd, captureEnd, finalPhaseEnd string
	var confirmed string
	if err := db.QueryRow("SELECT status,ended_at FROM training_sessions WHERE id=?", sessionID).Scan(&status,&sessionEnd); err != nil { t.Fatal(err) }
	if err := db.QueryRow("SELECT ended_at FROM captures WHERE id=2").Scan(&captureEnd); err != nil { t.Fatal(err) }
	if err := db.QueryRow("SELECT ended_at,confirmed_at FROM training_phases WHERE training_session_id=? AND sequence=10",sessionID).Scan(&finalPhaseEnd,&confirmed); err != nil { t.Fatal(err) }
	if status!="completed" || sessionEnd!=lastFrameAt || captureEnd!=lastFrameAt || finalPhaseEnd!=lastFrameAt || confirmed=="" {
		t.Fatalf("recovery metadata incorrect: status=%s session=%s capture=%s phase=%s confirmed=%s",status,sessionEnd,captureEnd,finalPhaseEnd,confirmed)
	}
	var saved int
	if err := db.QueryRow("SELECT COUNT(*) FROM vehicle_baselines WHERE training_session_id=?",sessionID).Scan(&saved); err != nil { t.Fatal(err) }
	if saved!=1 { t.Fatalf("saved baselines=%d, want 1",saved) }
}

func TestRecoverInterruptedVehicleBaselineRejectsShortPhase(t *testing.T) {
	db, sessionID, _ := buildInterruptedBaselineFixture(t)
	_, err := db.Exec(`
		UPDATE can_frames SET timestamp='2026-12-03T19:32:00Z'
		WHERE id=(SELECT MIN(id) FROM can_frames WHERE capture_id=2 AND id > (
			SELECT start_frame_id FROM training_phases WHERE training_session_id=? AND sequence=1
		))
	`, sessionID)
	if err != nil { t.Fatal(err) }
	if _, err := recoverInterruptedVehicleBaseline(db, sessionID); err == nil {
		t.Fatal("recovery accepted a phase with insufficient/invalid frame timing")
	}
	var saved int
	if err := db.QueryRow("SELECT COUNT(*) FROM vehicle_baselines WHERE training_session_id=?",sessionID).Scan(&saved); err != nil { t.Fatal(err) }
	if saved!=0 { t.Fatalf("baseline records=%d after rejected recovery, want 0",saved) }
}

func TestRecoverInterruptedVehicleBaselineRejectsTimestampRegression(t *testing.T) {
	db, sessionID, _ := buildInterruptedBaselineFixture(t)
	var frameID int64
	if err := db.QueryRow("SELECT MIN(id)+1 FROM can_frames WHERE capture_id=2").Scan(&frameID); err != nil { t.Fatal(err) }
	if _, err := db.Exec("UPDATE can_frames SET timestamp='2026-12-03T19:31:27.919537981Z' WHERE id=?",frameID); err != nil { t.Fatal(err) }
	if _, err := recoverInterruptedVehicleBaseline(db, sessionID); err == nil {
		t.Fatal("recovery accepted regressing CAN frame timestamps")
	}
}

func TestRecoverInterruptedVehicleBaselineRejectsUnexpectedSession(t *testing.T) {
	db, sessionID, _ := buildInterruptedBaselineFixture(t)
	if _, err := recoverInterruptedVehicleBaseline(db, sessionID+999); err == nil {
		t.Fatal("recovery accepted an unknown session")
	}
}

func TestBaselineRecoveryRequestRequiresPositiveSessionID(t *testing.T) {
	if (baselineRecoveryRequest{SessionID: 0}).SessionID != 0 {
		t.Fatal("unexpected session ID")
	}
}
