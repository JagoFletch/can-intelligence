package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const baselineRecoveryClockTolerance = 5 * time.Minute

type baselineRecoveryRequest struct {
	SessionID int64 `json:"session_id"`
}

// recoverInterruptedVehicleBaseline validates retained frame evidence and atomically
// saves a baseline without modifying or deleting any CAN frames.
func recoverInterruptedVehicleBaseline(db *sql.DB, sessionID int64) (*vehicleBaselineRecord, error) {
	if sessionID <= 0 {
		return nil, fmt.Errorf("a valid training session ID is required")
	}
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	rollback := func(cause error) (*vehicleBaselineRecord, error) {
		_ = tx.Rollback()
		return nil, cause
	}

	var protocol, status, sessionStartedAt, sessionError, sessionInterface string
	var captureID, networkID, sessionBitrate int64
	if err := tx.QueryRow(`
		SELECT protocol,status,started_at,COALESCE(error,''),capture_id,network_id,interface,COALESCE(bitrate,0)
		FROM training_sessions WHERE id = ?
	`, sessionID).Scan(&protocol, &status, &sessionStartedAt, &sessionError, &captureID, &networkID, &sessionInterface, &sessionBitrate); err != nil {
		return rollback(fmt.Errorf("cannot load training session: %w", err))
	}
	if protocol != vehicleBaselineProtocolKey || status != "interrupted" {
		return rollback(fmt.Errorf("only an interrupted vehicle baseline session can be recovered"))
	}
	if !strings.Contains(sessionError, "Application restarted before training was completed") {
		return rollback(fmt.Errorf("the session was not interrupted by the expected application-restart condition"))
	}
	if sessionInterface != "can0" || sessionBitrate <= 0 {
		return rollback(fmt.Errorf("the session does not identify a valid physical CAN capture"))
	}
	var runningSessions int
	if err := tx.QueryRow("SELECT COUNT(*) FROM training_sessions WHERE status = 'running'").Scan(&runningSessions); err != nil {
		return rollback(err)
	}
	if runningSessions != 0 {
		return rollback(fmt.Errorf("another guided training session is still running"))
	}
	var existingBaseline int
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM vehicle_baselines)").Scan(&existingBaseline); err != nil {
		return rollback(err)
	}
	if existingBaseline != 0 {
		return rollback(fmt.Errorf("a vehicle baseline is already saved; recovery will not replace it"))
	}

	var captureStartedAt, captureEndedAt, captureInterface, captureMode, captureDescription string
	var captureBitrate, captureNetworkID sql.NullInt64
	var storedFrameCount int64
	if err := tx.QueryRow(`
		SELECT started_at,COALESCE(ended_at,''),interface,mode,COALESCE(description,''),
		       bitrate,network_id,frame_count
		FROM captures WHERE id = ?
	`, captureID).Scan(&captureStartedAt, &captureEndedAt, &captureInterface, &captureMode,
		&captureDescription, &captureBitrate, &captureNetworkID, &storedFrameCount); err != nil {
		return rollback(fmt.Errorf("cannot load original CAN capture: %w", err))
	}
	if captureInterface != "can0" || captureMode != "listen-only" ||
		!captureBitrate.Valid || captureBitrate.Int64 != sessionBitrate ||
		!captureNetworkID.Valid || captureNetworkID.Int64 != networkID {
		return rollback(fmt.Errorf("capture metadata does not match the interrupted baseline session"))
	}
	if captureEndedAt == "" || !strings.Contains(captureDescription, "[interrupted by application restart]") {
		return rollback(fmt.Errorf("capture is not marked as closed by the expected application restart"))
	}

	var actualFrameCount, distinctCANIDs, errorFrames, remoteFrames, minFrameID, maxFrameID int64
	var firstFrameAt, lastFrameAt string
	if err := tx.QueryRow(`
		SELECT COUNT(*),COUNT(DISTINCT can_id),COALESCE(SUM(is_error),0),COALESCE(SUM(is_remote),0),
		       COALESCE(MIN(id),0),COALESCE(MAX(id),0)
		FROM can_frames WHERE capture_id = ?
	`, captureID).Scan(&actualFrameCount, &distinctCANIDs, &errorFrames, &remoteFrames,
		&minFrameID, &maxFrameID); err != nil {
		return rollback(fmt.Errorf("cannot inspect retained CAN frames: %w", err))
	}
	if err := tx.QueryRow("SELECT timestamp FROM can_frames WHERE capture_id = ? ORDER BY id LIMIT 1", captureID).Scan(&firstFrameAt); err != nil {
		return rollback(fmt.Errorf("cannot read first CAN frame timestamp: %w", err))
	}
	if err := tx.QueryRow("SELECT timestamp FROM can_frames WHERE capture_id = ? ORDER BY id DESC LIMIT 1", captureID).Scan(&lastFrameAt); err != nil {
		return rollback(fmt.Errorf("cannot read final CAN frame timestamp: %w", err))
	}
	if actualFrameCount == 0 || distinctCANIDs == 0 || actualFrameCount != storedFrameCount {
		return rollback(fmt.Errorf("capture frame count or CAN ID coverage does not match its stored capture record"))
	}
	if errorFrames != 0 || remoteFrames != 0 {
		return rollback(fmt.Errorf("capture contains CAN error or remote frames; automatic baseline recovery is refused"))
	}

	parseUTC := func(value, field string) (time.Time, error) {
		parsed, parseErr := time.Parse(time.RFC3339Nano, value)
		if parseErr != nil {
			return time.Time{}, fmt.Errorf("invalid %s timestamp: %w", field, parseErr)
		}
		return parsed, nil
	}
	firstTime, err := parseUTC(firstFrameAt, "first CAN frame")
	if err != nil {
		return rollback(err)
	}
	lastTime, err := parseUTC(lastFrameAt, "last CAN frame")
	if err != nil {
		return rollback(err)
	}
	captureStartTime, err := parseUTC(captureStartedAt, "capture start")
	if err != nil {
		return rollback(err)
	}
	captureEndTime, err := parseUTC(captureEndedAt, "capture end")
	if err != nil {
		return rollback(err)
	}
	if firstTime.Before(captureStartTime.Add(-5 * time.Second)) {
		return rollback(fmt.Errorf("the first frame predates the original capture start"))
	}
	if lastTime.Sub(captureEndTime) > baselineRecoveryClockTolerance ||
		captureEndTime.Sub(lastTime) > baselineRecoveryClockTolerance {
		return rollback(fmt.Errorf("capture end differs from the final frame by more than the permitted clock-correction window"))
	}
	if maxFrameID <= minFrameID {
		return rollback(fmt.Errorf("capture frame ID range is invalid"))
	}

	// Validate every stored frame timestamp in frame-ID order. This deliberately
	// does not trust the wall-clock capture/session ended_at values.
	frameRows, err := tx.Query("SELECT timestamp FROM can_frames WHERE capture_id = ? ORDER BY id", captureID)
	if err != nil {
		return rollback(err)
	}
	var previous time.Time
	for frameRows.Next() {
		var raw string
		if err := frameRows.Scan(&raw); err != nil {
			_ = frameRows.Close()
			return rollback(err)
		}
		current, parseErr := parseUTC(raw, "CAN frame")
		if parseErr != nil {
			_ = frameRows.Close()
			return rollback(parseErr)
		}
		if !previous.IsZero() && current.Before(previous) {
			_ = frameRows.Close()
			return rollback(fmt.Errorf("CAN frame timestamps regress when ordered by frame ID"))
		}
		previous = current
	}
	if err := frameRows.Err(); err != nil {
		_ = frameRows.Close()
		return rollback(err)
	}
	if err := frameRows.Close(); err != nil {
		return rollback(err)
	}
	if previous.IsZero() || !previous.Equal(lastTime) {
		return rollback(fmt.Errorf("the final CAN frame timestamp could not be verified"))
	}

	definition := trainingProtocols[vehicleBaselineProtocolKey]
	type savedPhase struct {
		sequence int
		key string
		startFrameID int64
		endFrameID int64
		endedAt string
		confirmedAt sql.NullString
	}
	phaseRows, err := tx.Query(`
		SELECT sequence,phase_key,start_frame_id,COALESCE(end_frame_id,0),
		       COALESCE(ended_at,''),confirmed_at
		FROM training_phases WHERE training_session_id = ? ORDER BY sequence
	`, sessionID)
	if err != nil {
		return rollback(err)
	}
	var phases []savedPhase
	for phaseRows.Next() {
		var phase savedPhase
		if err := phaseRows.Scan(&phase.sequence, &phase.key, &phase.startFrameID,
			&phase.endFrameID, &phase.endedAt, &phase.confirmedAt); err != nil {
			_ = phaseRows.Close()
			return rollback(err)
		}
		phases = append(phases, phase)
	}
	if err := phaseRows.Err(); err != nil {
		_ = phaseRows.Close()
		return rollback(err)
	}
	if err := phaseRows.Close(); err != nil {
		return rollback(err)
	}
	if len(phases) != len(definition.Phases) {
		return rollback(fmt.Errorf("baseline has %d phases; exactly %d are required", len(phases), len(definition.Phases)))
	}

	var previousEndFrameID int64
	for index, phase := range phases {
		expected := definition.Phases[index]
		if phase.sequence != index+1 || phase.key != expected.Key {
			return rollback(fmt.Errorf("baseline phase %d does not match the required protocol", index+1))
		}
		if index > 0 && phase.startFrameID != previousEndFrameID {
			return rollback(fmt.Errorf("baseline phase %d does not begin at the previous phase boundary", index+1))
		}
		if phase.endFrameID <= phase.startFrameID || phase.endFrameID > maxFrameID {
			return rollback(fmt.Errorf("baseline phase %d has an invalid frame boundary", index+1))
		}
		if index < len(phases)-1 {
			if phase.endedAt == "" || !phase.confirmedAt.Valid || phase.confirmedAt.String == "" {
				return rollback(fmt.Errorf("baseline phase %d was not confirmed", index+1))
			}
		} else if phase.confirmedAt.Valid && phase.confirmedAt.String != "" {
			return rollback(fmt.Errorf("final baseline phase is unexpectedly already confirmed"))
		}

		var phaseFrames, phaseIDs, phaseErrors, phaseRemote int64
		var phaseFirstAt, phaseLastAt string
		if err := tx.QueryRow(`
			SELECT COUNT(*),COUNT(DISTINCT can_id),COALESCE(SUM(is_error),0),COALESCE(SUM(is_remote),0)
			FROM can_frames WHERE capture_id = ? AND id > ? AND id <= ?
		`, captureID, phase.startFrameID, phase.endFrameID).Scan(
			&phaseFrames, &phaseIDs, &phaseErrors, &phaseRemote); err != nil {
			return rollback(err)
		}
		if phaseFrames > 0 {
			if err := tx.QueryRow("SELECT timestamp FROM can_frames WHERE capture_id = ? AND id > ? AND id <= ? ORDER BY id LIMIT 1",
				captureID, phase.startFrameID, phase.endFrameID).Scan(&phaseFirstAt); err != nil {
				return rollback(err)
			}
			if err := tx.QueryRow("SELECT timestamp FROM can_frames WHERE capture_id = ? AND id > ? AND id <= ? ORDER BY id DESC LIMIT 1",
				captureID, phase.startFrameID, phase.endFrameID).Scan(&phaseLastAt); err != nil {
				return rollback(err)
			}
		}
		if phaseFrames == 0 || phaseIDs == 0 || phaseErrors != 0 || phaseRemote != 0 {
			return rollback(fmt.Errorf("baseline phase %d has incomplete or invalid CAN frame evidence", index+1))
		}
		phaseFirstTime, parseErr := parseUTC(phaseFirstAt, fmt.Sprintf("phase %d first frame", index+1))
		if parseErr != nil {
			return rollback(parseErr)
		}
		phaseLastTime, parseErr := parseUTC(phaseLastAt, fmt.Sprintf("phase %d last frame", index+1))
		if parseErr != nil {
			return rollback(parseErr)
		}
		if phaseLastTime.Sub(phaseFirstTime) < time.Duration(expected.DurationSeconds)*time.Second {
			return rollback(fmt.Errorf("baseline phase %d has only %s of frame-timestamp coverage; %d seconds are required",
				index+1, phaseLastTime.Sub(phaseFirstTime).Round(time.Millisecond), expected.DurationSeconds))
		}
		previousEndFrameID = phase.endFrameID
	}
	if phases[len(phases)-1].endFrameID != maxFrameID {
		return rollback(fmt.Errorf("final baseline phase does not extend to the final captured frame"))
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	recoveredDescription := strings.Replace(captureDescription,
		"[interrupted by application restart]",
		"[baseline recovered after validated frame timestamps]", 1)
	if recoveredDescription == captureDescription {
		recoveredDescription += " [baseline recovered after validated frame timestamps]"
	}
	if _, err := tx.Exec("UPDATE training_phases SET ended_at = ?,confirmed_at = ?,end_frame_id = ? WHERE training_session_id = ? AND sequence = ? AND confirmed_at IS NULL",
		lastFrameAt, now, maxFrameID, sessionID, len(phases)); err != nil {
		return rollback(err)
	}
	if _, err := tx.Exec("UPDATE training_sessions SET status = 'completed',ended_at = ?,error = ? WHERE id = ? AND status = 'interrupted'",
		lastFrameAt, "Recovered after validating all baseline phase frame timestamps following a system clock correction.", sessionID); err != nil {
		return rollback(err)
	}
	if _, err := tx.Exec("UPDATE captures SET ended_at = ?,description = ? WHERE id = ?",
		lastFrameAt, recoveredDescription, captureID); err != nil {
		return rollback(err)
	}
	var baselineFrameCount, baselineDistinctCANIDs int64
	if err := tx.QueryRow(`
		SELECT COUNT(*),COUNT(DISTINCT f.can_id)
		FROM can_frames f
		JOIN training_phases p ON p.training_session_id = ?
		WHERE f.capture_id = ?
		  AND f.id > p.start_frame_id AND f.id <= p.end_frame_id
		  AND f.is_error = 0 AND f.is_remote = 0
	`, sessionID, captureID).Scan(&baselineFrameCount, &baselineDistinctCANIDs); err != nil {
		return rollback(fmt.Errorf("cannot calculate recovered baseline phase coverage: %w", err))
	}
	if baselineFrameCount == 0 || baselineDistinctCANIDs == 0 {
		return rollback(fmt.Errorf("recovered baseline phases contain no valid CAN frames"))
	}
	if _, err := tx.Exec(`
		INSERT INTO vehicle_baselines
		(training_session_id,capture_id,network_id,interface,bitrate,started_at,completed_at,frame_count,distinct_can_ids)
		VALUES (?,?,?,?,?,?,?,?,?)
	`, sessionID, captureID, networkID, sessionInterface, sessionBitrate,
		sessionStartedAt, lastFrameAt, baselineFrameCount, baselineDistinctCANIDs); err != nil {
		return rollback(fmt.Errorf("cannot save recovered vehicle baseline: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("cannot commit recovered vehicle baseline: %w", err)
	}
	return latestVehicleBaseline(db)
}

func (a *App) handleTrainingBaselineRecovery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.db == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Database is unavailable"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	var request baselineRecoveryRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.SessionID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Provide a valid session_id"})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()
	if a.training != nil {
		a.training.mu.Lock()
		defer a.training.mu.Unlock()
	}
	record, err := recoverInterruptedVehicleBaseline(a.db, request.SessionID)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "message": "Original vehicle baseline recovered from validated retained CAN frame evidence.", "baseline": record})
}
