package main

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

type baselineMessageKey struct { CANID int64; Extended bool; DLC int }
type baselineMessageAggregate struct { Frames int64; Payloads map[string]struct{} }
type baselinePhaseAggregate struct { Duration float64; Messages map[baselineMessageKey]*baselineMessageAggregate }
type baselinePhaseBoundary struct {
	Sequence int
	Key, Label, StartedAt, EndedAt string
	StartFrame, EndFrame int64
}
type baselineComparisonMessage struct {
	CANID string `json:"can_id"`
	Format string `json:"format"`
	DLC int `json:"dlc"`
	TestSeen bool `json:"test_seen"`
	TestFrames int64 `json:"test_frames"`
	TestFramesPerSecond float64 `json:"test_frames_per_second"`
	TestDistinctPayloads int `json:"test_distinct_payloads"`
	ReferenceSeen bool `json:"reference_seen"`
	ReferenceFrames int64 `json:"reference_frames"`
	ReferenceFramesPerSecond float64 `json:"reference_frames_per_second"`
	ReferenceDistinctPayloads int `json:"reference_distinct_payloads"`
	SharedPayloads int `json:"shared_payloads"`
	NewPayloads int `json:"new_payloads"`
}
type baselineComparisonPhase struct {
	Sequence int `json:"sequence"`
	Key string `json:"key"`
	Label string `json:"label"`
	ReferenceState string `json:"reference_state,omitempty"`
	ComparisonStatus string `json:"comparison_status"`
	FramesSaved int64 `json:"frames_saved"`
	DistinctCANIDs int `json:"distinct_can_ids"`
	Messages []baselineComparisonMessage `json:"messages"`
}
type baselineComparisonSession struct {
	ID int64 `json:"id"`
	Protocol string `json:"protocol"`
	Status string `json:"status"`
	StartedAt string `json:"started_at"`
	Phases []baselineComparisonPhase `json:"phases"`
}
type baselineComparisonReport struct {
	Baseline *vehicleBaselineRecord `json:"baseline"`
	Sessions []baselineComparisonSession `json:"sessions"`
	Note string `json:"note"`
}

func baselineReferenceState(protocol, phaseKey string) (string, bool) {
	if protocol == "ignition" {
		switch phaseKey {
		case "ignition_position_0_baseline", "ignition_position_0_returned":
			return "position_0", true
		case "ignition_position_1", "ignition_position_1_settled":
			return "position_1", true
		case "ignition_position_2":
			return "position_2", true
		case "ignition_position_1_transition", "ignition_return_to_position_1":
			return "transition", true
		}
		return "", false
	}
	switch {
	case protocol == "brake", protocol == "accelerator",
		strings.HasPrefix(protocol, "passenger_window_"),
		strings.HasPrefix(protocol, "driver_window_"),
		strings.HasPrefix(protocol, "lock_button"),
		strings.HasPrefix(protocol, "unlock_button"),
		strings.HasPrefix(protocol, "infotainment_"),
		strings.HasPrefix(protocol, "speed_limiter"),
		strings.HasPrefix(protocol, "cruise_"):
		return "position_2", true
	case protocol == "hazards", protocol == "driver_door",
		protocol == "passenger_door", protocol == "sliding_door":
		return "position_0", true
	case strings.HasPrefix(protocol, "gear_"):
		if strings.HasSuffix(phaseKey, "_baseline") {
			return "position_0", true
		}
		return "position_2", true
	default:
		// Clutch and central-locking protocols do not yet specify ignition
		// state precisely enough for a safe baseline comparison.
		return "", false
	}
}

func baselineReferencePhaseKeys(state string) []string {
	switch state {
	case "position_0":
		return []string{"baseline_position_0_initial", "baseline_position_0_returned"}
	case "position_1":
		return []string{"baseline_position_1_settled", "baseline_position_1_settled_return"}
	case "position_2":
		return []string{"baseline_position_2_settled"}
	case "transition":
		return []string{"baseline_position_1_transition"}
	default:
		return nil
	}
}

func baselineDuration(startedAt, endedAt string) float64 {
	start, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil { return 1 }
	end := time.Now()
	if endedAt != "" {
		if parsed, parseErr := time.Parse(time.RFC3339Nano, endedAt); parseErr == nil { end = parsed }
	}
	seconds := end.Sub(start).Seconds()
	if seconds < 1 { return 1 }
	return seconds
}

func loadBaselinePhaseBoundaries(db *sql.DB, sessionID, captureID int64) (map[string]baselinePhaseBoundary, error) {
	rows, err := db.Query(`
		SELECT sequence, phase_key, label, started_at, COALESCE(ended_at,''),
		       start_frame_id,
		       COALESCE(end_frame_id,
		         (SELECT COALESCE(MAX(id),0) FROM can_frames WHERE capture_id = ?), start_frame_id)
		FROM training_phases WHERE training_session_id = ? ORDER BY sequence
	`, captureID, sessionID)
	if err != nil { return nil, err }
	defer rows.Close()
	result := make(map[string]baselinePhaseBoundary)
	for rows.Next() {
		var phase baselinePhaseBoundary
		if err := rows.Scan(&phase.Sequence, &phase.Key, &phase.Label, &phase.StartedAt,
			&phase.EndedAt, &phase.StartFrame, &phase.EndFrame); err != nil { return nil, err }
		result[phase.Key] = phase
	}
	return result, rows.Err()
}

func readBaselinePhaseAggregate(db *sql.DB, captureID int64, phase baselinePhaseBoundary) (*baselinePhaseAggregate, error) {
	result := &baselinePhaseAggregate{Duration: baselineDuration(phase.StartedAt, phase.EndedAt), Messages: make(map[baselineMessageKey]*baselineMessageAggregate)}
	rows, err := db.Query(`
		SELECT can_id, is_extended, dlc, data FROM can_frames
		WHERE capture_id = ? AND id > ? AND id <= ? AND is_remote = 0 AND is_error = 0
		ORDER BY id
	`, captureID, phase.StartFrame, phase.EndFrame)
	if err != nil { return nil, err }
	defer rows.Close()
	for rows.Next() {
		var canID int64
		var extended, dlc int
		var data []byte
		if err := rows.Scan(&canID, &extended, &dlc, &data); err != nil { return nil, err }
		key := baselineMessageKey{CANID: canID, Extended: extended != 0, DLC: dlc}
		message := result.Messages[key]
		if message == nil {
			message = &baselineMessageAggregate{Payloads: make(map[string]struct{})}
			result.Messages[key] = message
		}
		message.Frames++
		message.Payloads[hex.EncodeToString(data)] = struct{}{}
	}
	return result, rows.Err()
}

func mergeBaselineAggregate(target, source *baselinePhaseAggregate) {
	target.Duration += source.Duration
	for key, incoming := range source.Messages {
		message := target.Messages[key]
		if message == nil {
			message = &baselineMessageAggregate{Payloads: make(map[string]struct{})}
			target.Messages[key] = message
		}
		message.Frames += incoming.Frames
		for payload := range incoming.Payloads { message.Payloads[payload] = struct{}{} }
	}
}

func buildBaselineComparisonReport(db *sql.DB) (*baselineComparisonReport, error) {
	baseline, err := latestVehicleBaseline(db)
	if err != nil { return nil, err }
	report := &baselineComparisonReport{
		Baseline: baseline, Sessions: make([]baselineComparisonSession, 0),
		Note: "Baseline presence is context, not a noise filter. Raw frames and messages are never removed. New payloads are differences from the reference, not proof of a control signal.",
	}
	if baseline == nil { return report, nil }

	basePhases, err := loadBaselinePhaseBoundaries(db, baseline.TrainingSessionID, baseline.CaptureID)
	if err != nil { return nil, fmt.Errorf("cannot load baseline phases: %w", err) }
	references := make(map[string]*baselinePhaseAggregate)
	for _, state := range []string{"position_0", "position_1", "position_2", "transition"} {
		reference := &baselinePhaseAggregate{Messages: make(map[baselineMessageKey]*baselineMessageAggregate)}
		for _, phaseKey := range baselineReferencePhaseKeys(state) {
			phase, ok := basePhases[phaseKey]
			if !ok { continue }
			aggregate, err := readBaselinePhaseAggregate(db, baseline.CaptureID, phase)
			if err != nil { return nil, fmt.Errorf("cannot read baseline state %s: %w", state, err) }
			mergeBaselineAggregate(reference, aggregate)
		}
		references[state] = reference
	}

	rows, err := db.Query(`
		SELECT id, protocol, status, started_at, capture_id, network_id, interface, COALESCE(bitrate,0)
		FROM training_sessions WHERE protocol <> ? ORDER BY id DESC
	`, vehicleBaselineProtocolKey)
	if err != nil { return nil, err }
	type sessionRow struct {
		ID int64
		Protocol, Status, StartedAt string
		CaptureID, NetworkID, Bitrate int64
		Interface string
	}
	var sessions []sessionRow
	for rows.Next() {
		var item sessionRow
		if err := rows.Scan(&item.ID, &item.Protocol, &item.Status, &item.StartedAt,
			&item.CaptureID, &item.NetworkID, &item.Interface, &item.Bitrate); err != nil {
			_ = rows.Close()
			return nil, err
		}
		sessions = append(sessions, item)
	}
	if err := rows.Err(); err != nil { _ = rows.Close(); return nil, err }
	if err := rows.Close(); err != nil { return nil, err }

	for _, session := range sessions {
		sessionResult := baselineComparisonSession{
			ID: session.ID, Protocol: session.Protocol, Status: session.Status,
			StartedAt: session.StartedAt, Phases: make([]baselineComparisonPhase, 0),
		}
		compatible := session.NetworkID == baseline.NetworkID &&
			session.Interface == baseline.Interface && session.Bitrate == baseline.Bitrate
		phaseMap, err := loadBaselinePhaseBoundaries(db, session.ID, session.CaptureID)
		if err != nil { return nil, fmt.Errorf("cannot load phases for session %d: %w", session.ID, err) }
		phases := make([]baselinePhaseBoundary, 0, len(phaseMap))
		for _, phase := range phaseMap { phases = append(phases, phase) }
		sort.Slice(phases, func(i, j int) bool { return phases[i].Sequence < phases[j].Sequence })

		for _, phase := range phases {
			test, err := readBaselinePhaseAggregate(db, session.CaptureID, phase)
			if err != nil { return nil, err }
			state, known := baselineReferenceState(session.Protocol, phase.Key)
			status := "matched"
			var reference *baselinePhaseAggregate
			switch {
			case len(test.Messages) == 0:
				status = "no_test_frames"
			case !known:
				status = "unknown_ignition_state"
			case !compatible:
				status = "capture_mismatch"
			case references[state] == nil || references[state].Duration <= 0 || len(references[state].Messages) == 0:
				status = "reference_phase_unavailable"
			default:
				reference = references[state]
			}

			phaseResult := baselineComparisonPhase{
				Sequence: phase.Sequence, Key: phase.Key, Label: phase.Label,
				ReferenceState: state, ComparisonStatus: status,
				Messages: make([]baselineComparisonMessage, 0),
			}
			testIDs := make(map[int64]struct{})
			for key, message := range test.Messages {
				phaseResult.FramesSaved += message.Frames
				testIDs[key.CANID] = struct{}{}
			}
			phaseResult.DistinctCANIDs = len(testIDs)

			keys := make(map[baselineMessageKey]struct{})
			for key := range test.Messages { keys[key] = struct{}{} }
			if reference != nil { for key := range reference.Messages { keys[key] = struct{}{} } }
			orderedKeys := make([]baselineMessageKey, 0, len(keys))
			for key := range keys { orderedKeys = append(orderedKeys, key) }
			sort.Slice(orderedKeys, func(i, j int) bool {
				if orderedKeys[i].CANID != orderedKeys[j].CANID { return orderedKeys[i].CANID < orderedKeys[j].CANID }
				if orderedKeys[i].Extended != orderedKeys[j].Extended { return !orderedKeys[i].Extended }
				return orderedKeys[i].DLC < orderedKeys[j].DLC
			})
			for _, key := range orderedKeys {
				testMessage := test.Messages[key]
				var referenceMessage *baselineMessageAggregate
				if reference != nil { referenceMessage = reference.Messages[key] }
				item := baselineComparisonMessage{CANID: fmt.Sprintf("0x%03X", key.CANID), Format: "Standard", DLC: key.DLC}
				if key.Extended { item.CANID = fmt.Sprintf("0x%08X", key.CANID); item.Format = "Extended" }
				if testMessage != nil {
					item.TestSeen = true
					item.TestFrames = testMessage.Frames
					item.TestDistinctPayloads = len(testMessage.Payloads)
					item.TestFramesPerSecond = float64(testMessage.Frames) / test.Duration
				}
				if referenceMessage != nil {
					item.ReferenceSeen = true
					item.ReferenceFrames = referenceMessage.Frames
					item.ReferenceDistinctPayloads = len(referenceMessage.Payloads)
					item.ReferenceFramesPerSecond = float64(referenceMessage.Frames) / reference.Duration
				}
				if reference != nil && testMessage != nil {
					for payload := range testMessage.Payloads {
						if referenceMessage != nil {
							if _, found := referenceMessage.Payloads[payload]; found { item.SharedPayloads++ } else { item.NewPayloads++ }
						} else { item.NewPayloads++ }
					}
				}
				phaseResult.Messages = append(phaseResult.Messages, item)
			}
			sessionResult.Phases = append(sessionResult.Phases, phaseResult)
		}
		report.Sessions = append(report.Sessions, sessionResult)
	}
	return report, nil
}

func (a *App) handleBaselineAnalysis(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	report, err := buildBaselineComparisonReport(a.db)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot compare training data with vehicle baseline: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, report)
}
