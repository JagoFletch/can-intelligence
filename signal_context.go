package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type signalContextPhase struct {
	contextType string
	protocol string
	sourcePhaseID int64
	sessionID int64
	captureID int64
	startFrameID int64
	endFrameID int64
	phaseKey string
	referenceState string
}

type signalContextCandidate struct {
	id int64
	signalCandidate
}

type signalTransitionEvent struct {
	At string `json:"at"`
	From uint64 `json:"from"`
	To uint64 `json:"to"`
}

const maximumStoredTransitionEvents = 4096

type signalContextStats struct {
	transitionEvents []signalTransitionEvent
	transitionEventsTruncated bool
	samples int64
	minimum uint64
	maximum uint64
	hasValue bool
	previous uint64
	hasPrevious bool
	changes int64
	firstValue uint64
	lastValue uint64
	leadingRun int64
	trailingRun int64
	leadingRunOpen bool
	counts map[uint64]int
	transitionIntervals []float64
	lastTransitionAt time.Time
	hasTransitionAt bool
	lastTimestamp time.Time
	hasTimestamp bool
	timingValid bool
}

const minimumSignalContextSamples = 3

func newSignalContextStats() *signalContextStats {
	return &signalContextStats{counts: make(map[uint64]int), leadingRunOpen: true, timingValid: true}
}

func signalValue(data []byte, candidate signalCandidate) (uint64, bool) {
	if candidate.StartBit < 0 || candidate.BitLength < 1 || candidate.BitLength > 64 {
		return 0, false
	}
	if candidate.BitLength == 1 && candidate.ByteOrder == "little_endian" {
		if candidate.StartBit >= len(data)*8 {
			return 0, false
		}
		return uint64((data[candidate.StartBit/8] >> uint(candidate.StartBit%8)) & 1), true
	}
	if candidate.StartBit%8 != 0 {
		return 0, false
	}
	position := candidate.StartBit / 8
	switch {
	case candidate.BitLength == 8 && candidate.ByteOrder == "unsigned":
		if position >= len(data) { return 0, false }
		return uint64(data[position]), true
	case candidate.BitLength == 16 && candidate.ByteOrder == "little_endian":
		if position+1 >= len(data) { return 0, false }
		return uint64(data[position]) | uint64(data[position+1])<<8, true
	case candidate.BitLength == 16 && candidate.ByteOrder == "big_endian":
		if position+1 >= len(data) { return 0, false }
		return uint64(data[position+1]) | uint64(data[position])<<8, true
	default:
		return 0, false
	}
}

func (s *signalContextStats) add(value uint64) {
	s.addTimed(value, time.Time{})
}

func (s *signalContextStats) addTimed(value uint64, timestamp time.Time) {
	if timestamp.IsZero() {
		s.timingValid = false
		s.transitionEvents = nil
		s.transitionEventsTruncated = true
	} else if s.hasTimestamp && !timestamp.After(s.lastTimestamp) {
		s.timingValid = false
		s.transitionIntervals = nil
		s.transitionEvents = nil
		s.transitionEventsTruncated = true
		s.hasTransitionAt = false
	} else {
		s.lastTimestamp = timestamp
		s.hasTimestamp = true
	}

	s.samples++
	if !s.hasValue {
		s.minimum, s.maximum = value, value
		s.firstValue = value
		s.leadingRun = 1
		s.trailingRun = 1
		s.hasValue = true
	} else {
		if value < s.minimum { s.minimum = value }
		if value > s.maximum { s.maximum = value }
		if s.leadingRunOpen {
			if value == s.firstValue { s.leadingRun++ } else { s.leadingRunOpen = false }
		}
		if s.hasPrevious && s.previous == value { s.trailingRun++ } else { s.trailingRun = 1 }
	}
	if s.hasPrevious && s.previous != value {
		s.changes++
		if s.timingValid && !timestamp.IsZero() {
			if len(s.transitionEvents) < maximumStoredTransitionEvents {
				s.transitionEvents = append(s.transitionEvents, signalTransitionEvent{
					At: timestamp.UTC().Format(time.RFC3339Nano), From: s.previous, To: value,
				})
			} else {
				s.transitionEventsTruncated = true
			}
			if s.hasTransitionAt {
				interval := timestamp.Sub(s.lastTransitionAt).Seconds()
				if interval <= 0 || interval > 30 {
					s.timingValid = false
					s.transitionIntervals = nil
					s.hasTransitionAt = false
				} else {
					s.transitionIntervals = append(s.transitionIntervals, interval)
				}
			}
			if s.timingValid {
				s.lastTransitionAt = timestamp
				s.hasTransitionAt = true
			}
		}
	}
	s.previous, s.lastValue, s.hasPrevious = value, value, true
	if _, exists := s.counts[value]; exists || len(s.counts) < maximumUniqueValues {
		s.counts[value]++
	}
}

func (s *signalContextStats) leadingRunFraction() float64 {
	if s.samples == 0 { return 0 }
	return float64(s.leadingRun) / float64(s.samples)
}

func (s *signalContextStats) trailingRunFraction() float64 {
	if s.samples == 0 { return 0 }
	return float64(s.trailingRun) / float64(s.samples)
}

func (s *signalContextStats) changeRate() float64 {
	if s.samples < 2 { return 0 }
	return float64(s.changes) / float64(s.samples-1)
}

func (s *signalContextStats) transitionIntervalSummary() (int, float64, float64, float64, float64, float64, bool) {
	if !s.timingValid || !s.hasTimestamp || len(s.transitionIntervals) == 0 {
		return 0, 0, 0, 0, 0, 0, false
	}
	intervals := s.transitionIntervals
	var total float64
	minimum, maximum := intervals[0], intervals[0]
	for _, interval := range intervals {
		total += interval
		if interval < minimum { minimum = interval }
		if interval > maximum { maximum = interval }
	}
	mean := total / float64(len(intervals))
	var squared float64
	for _, interval := range intervals {
		delta := interval - mean
		squared += delta * delta
	}
	stddev := math.Sqrt(squared / float64(len(intervals)))
	cv := 0.0
	if mean > 0 { cv = stddev / mean }
	return len(intervals), mean, stddev, cv, minimum, maximum, true
}

func baselineStateForPhaseKey(key string) (string, bool) {
	switch key {
	case "baseline_position_0_initial", "baseline_position_0_returned":
		return "position_0", true
	case "baseline_position_1_settled", "baseline_position_1_settled_return":
		return "position_1", true
	case "baseline_position_2_settled":
		return "position_2", true
	case "baseline_position_1_transition":
		return "transition", true
	default:
		return "", false
	}
}

func loadSignalContextPhases(db *sql.DB, baseline *vehicleBaselineRecord) ([]signalContextPhase, error) {
	result := make([]signalContextPhase, 0)
	if baseline == nil { return result, nil }

	rows, err := db.Query(`
		SELECT id, phase_key, start_frame_id,
		       COALESCE(end_frame_id,
		         (SELECT COALESCE(MAX(id),0) FROM can_frames WHERE capture_id = ?))
		FROM training_phases WHERE training_session_id = ?
		ORDER BY sequence
	`, baseline.CaptureID, baseline.TrainingSessionID)
	if err != nil { return nil, err }
	for rows.Next() {
		var item signalContextPhase
		var key string
		if err := rows.Scan(&item.sourcePhaseID, &key, &item.startFrameID, &item.endFrameID); err != nil {
			_ = rows.Close(); return nil, err
		}
		state, ok := baselineStateForPhaseKey(key)
		if !ok { continue }
		item.contextType, item.protocol, item.sessionID, item.captureID = "baseline", vehicleBaselineProtocolKey, baseline.TrainingSessionID, baseline.CaptureID
		item.phaseKey, item.referenceState = key, state
		result = append(result, item)
	}
	if err := rows.Err(); err != nil { _ = rows.Close(); return nil, err }
	if err := rows.Close(); err != nil { return nil, err }

	sessions, err := db.Query(`
		SELECT id, protocol, capture_id
		FROM training_sessions
		WHERE status = 'completed' AND protocol <> ?
		  AND network_id = ? AND interface = ? AND COALESCE(bitrate,0) = ?
		ORDER BY id
	`, vehicleBaselineProtocolKey, baseline.NetworkID, baseline.Interface, baseline.Bitrate)
	if err != nil { return nil, err }
	type session struct { id, captureID int64; protocol string }
	var completed []session
	for sessions.Next() {
		var item session
		if err := sessions.Scan(&item.id, &item.protocol, &item.captureID); err != nil {
			_ = sessions.Close(); return nil, err
		}
		completed = append(completed, item)
	}
	if err := sessions.Err(); err != nil { _ = sessions.Close(); return nil, err }
	if err := sessions.Close(); err != nil { return nil, err }

	for _, session := range completed {
		phases, err := db.Query(`
			SELECT id, phase_key, start_frame_id,
			       COALESCE(end_frame_id,
			         (SELECT COALESCE(MAX(id),0) FROM can_frames WHERE capture_id = ?))
			FROM training_phases WHERE training_session_id = ? ORDER BY sequence
		`, session.captureID, session.id)
		if err != nil { return nil, err }
		for phases.Next() {
			var item signalContextPhase
			if err := phases.Scan(&item.sourcePhaseID, &item.phaseKey, &item.startFrameID, &item.endFrameID); err != nil {
				_ = phases.Close(); return nil, err
			}
			state, ok := baselineReferenceState(session.protocol, item.phaseKey)
			if !ok { continue }
			item.contextType, item.protocol, item.sessionID, item.captureID = "training", session.protocol, session.id, session.captureID
			item.referenceState = state
			result = append(result, item)
		}
		if err := phases.Err(); err != nil { _ = phases.Close(); return nil, err }
		if err := phases.Close(); err != nil { return nil, err }
	}
	return result, nil
}

func saveSignalContextObservations(tx *sql.Tx, reader *sql.DB, runID, messageID int64, candidates []signalContextCandidate, createdAt string) error {
	baseline, err := latestVehicleBaseline(reader)
	if err != nil { return fmt.Errorf("load baseline for signal context: %w", err) }
	phases, err := loadSignalContextPhases(reader, baseline)
	if err != nil { return fmt.Errorf("load signal context phases: %w", err) }
	for _, phase := range phases {
		rows, err := reader.Query(`
			SELECT f.timestamp, f.data
			FROM can_frames f
			JOIN captures c ON c.id = f.capture_id
			JOIN can_messages m ON m.network_id = c.network_id
			 AND m.can_id = f.can_id AND m.is_extended = f.is_extended
			WHERE m.id = ? AND f.capture_id = ?
			  AND f.id > ? AND f.id <= ?
			  AND f.is_remote = 0 AND f.is_error = 0
			ORDER BY f.id
		`, messageID, phase.captureID, phase.startFrameID, phase.endFrameID)
		if err != nil { return fmt.Errorf("read %s phase %d: %w", phase.contextType, phase.sourcePhaseID, err) }
		stats := make([]*signalContextStats, len(candidates))
		for i := range stats { stats[i] = newSignalContextStats() }
		for rows.Next() {
			var timestampText string
			var data []byte
			if err := rows.Scan(&timestampText, &data); err != nil { _ = rows.Close(); return err }
			timestamp, timestampErr := time.Parse(time.RFC3339Nano, timestampText)
			if timestampErr != nil { timestamp = time.Time{} }
			for i, candidate := range candidates {
				if value, ok := signalValue(data, candidate.signalCandidate); ok {
					stats[i].addTimed(value, timestamp)
				}
			}
		}
		rowsErr := rows.Err()
		closeErr := rows.Close()
		if rowsErr != nil { return rowsErr }
		if closeErr != nil { return closeErr }

		for i, stat := range stats {
			if stat.samples < minimumSignalContextSamples || !stat.hasValue { continue }
			counts := make(map[string]int, len(stat.counts))
			for value, count := range stat.counts { counts[strconv.FormatUint(value, 10)] = count }
			encoded, err := json.Marshal(counts)
			if err != nil { return err }
			intervalCount, meanInterval, stddevInterval, intervalCV, minimumInterval, maximumInterval, timingValid := stat.transitionIntervalSummary()
			transitionEventsJSONBytes, err := json.Marshal(stat.transitionEvents)
			if err != nil { return err }
			transitionEventsJSON := string(transitionEventsJSONBytes)
			_, err = tx.Exec(`
				INSERT OR REPLACE INTO signal_context_observations (
					run_id, candidate_id, message_id, context_type,
					source_phase_id, training_session_id, phase_key, reference_state,
					sample_count, unique_values, minimum_value, maximum_value,
					change_rate, value_counts_json, transition_count, first_value,
				last_value, leading_run_fraction, trailing_run_fraction,
				transition_events_json, transition_events_truncated,
				transition_interval_count, mean_transition_interval_seconds,
				stddev_transition_interval_seconds, transition_interval_cv,
				minimum_transition_interval_seconds, maximum_transition_interval_seconds,
				timing_valid, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, runID, candidates[i].id, messageID, phase.contextType,
				phase.sourcePhaseID, phase.sessionID, phase.phaseKey, phase.referenceState,
				stat.samples, len(stat.counts), stat.minimum, stat.maximum,
				stat.changeRate(), string(encoded), stat.changes, stat.firstValue,
				stat.lastValue, stat.leadingRunFraction(), stat.trailingRunFraction(),
			transitionEventsJSON, boolToInt(stat.transitionEventsTruncated),
			intervalCount, meanInterval, stddevInterval, intervalCV, minimumInterval, maximumInterval,
			boolToInt(timingValid), createdAt)
			if err != nil { return fmt.Errorf("save signal context observation: %w", err) }
		}
	}
	return nil
}

func rawJSONFromSQLiteText(value string) json.RawMessage {
	return json.RawMessage(value)
}

type signalContextObservation struct {
	CandidateID int64 `json:"candidate_id"`
	MessageID int64 `json:"message_id"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	ContextType string `json:"context_type"`
	Protocol string `json:"protocol"`
	TrainingSessionID int64 `json:"training_session_id"`
	PhaseKey string `json:"phase_key"`
	ReferenceState string `json:"reference_state"`
	SampleCount int64 `json:"sample_count"`
	UniqueValues int `json:"unique_values"`
	Minimum uint64 `json:"minimum"`
	Maximum uint64 `json:"maximum"`
	ChangeRate float64 `json:"change_rate"`
	TransitionCount int64 `json:"transition_count"`
	FirstValue uint64 `json:"first_value"`
	LastValue uint64 `json:"last_value"`
	LeadingRunFraction float64 `json:"leading_run_fraction"`
	TrailingRunFraction float64 `json:"trailing_run_fraction"`
	TransitionIntervalCount int `json:"transition_interval_count"`
	MeanTransitionIntervalSeconds float64 `json:"mean_transition_interval_seconds"`
	StdDevTransitionIntervalSeconds float64 `json:"stddev_transition_interval_seconds"`
	TransitionIntervalCV float64 `json:"transition_interval_cv"`
	MinimumTransitionIntervalSeconds float64 `json:"minimum_transition_interval_seconds"`
	MaximumTransitionIntervalSeconds float64 `json:"maximum_transition_interval_seconds"`
	TimingValid bool `json:"timing_valid"`
	TransitionEvents []signalTransitionEvent `json:"-"`
	TransitionEventsTruncated bool `json:"-"`
	PeriodicClassification string `json:"periodic_classification"`
	PeriodicReason string `json:"periodic_reason"`
	EstimatedCycleSeconds float64 `json:"estimated_cycle_seconds"`
	PeriodicSupportingSessions int `json:"periodic_supporting_sessions"`
	MomentaryPulseClassification string `json:"momentary_pulse_classification"`
	MomentaryPulseReason string `json:"momentary_pulse_reason"`
	MomentaryPulseSupportingSessions int `json:"momentary_pulse_supporting_sessions"`
	MomentaryPulseConfirmedSessions int `json:"momentary_pulse_confirmed_sessions"`
	MomentaryPulseDurationSeconds float64 `json:"momentary_pulse_duration_seconds"`
	StateEncodingClassification string `json:"state_encoding_classification"`
	StateEncodingReason string `json:"state_encoding_reason"`
	StateEncodingStateCount int `json:"state_encoding_state_count"`
	StateEncodingSupportingProtocols int `json:"state_encoding_supporting_protocols"`
	StateEncodingSupportingSessions int `json:"state_encoding_supporting_sessions"`
	StateEncodingStateMap string `json:"state_encoding_state_map"`
	ValueCounts json.RawMessage `json:"value_counts"`
	SupportingSessions int64 `json:"supporting_sessions"`
	SignalClassification string `json:"signal_classification"`
	ClassificationReason string `json:"classification_reason"`
	BaselineUniqueValues int `json:"baseline_unique_values"`
	TestUniqueValues int `json:"test_unique_values"`
	NewValues int `json:"new_values"`
	SharedValues int `json:"shared_values"`
	ChangedSessions int `json:"changed_sessions"`
	ConsistentSessions int `json:"consistent_sessions"`
	EvidenceScore float64 `json:"evidence_score"`
	ControlSequenceClassification string `json:"control_sequence_classification"`
	ControlSequenceReason string `json:"control_sequence_reason"`
	ControlSequenceSupportingSessions int `json:"control_sequence_supporting_sessions"`
	ControlSequenceConfirmedSessions int `json:"control_sequence_confirmed_sessions"`
	ControlSequenceRepetitions int `json:"control_sequence_repetitions"`
	ControlSequenceScore float64 `json:"control_sequence_score"`
}

func (a *App) handleSignalContext(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	var latestRunID int64
	var latestRunStatus string
	if err := a.db.QueryRow(`
		SELECT COALESCE(MAX(id),0),
		       COALESCE((SELECT status FROM signal_analysis_runs ORDER BY id DESC LIMIT 1),'')
		FROM signal_analysis_runs
	`).Scan(&latestRunID, &latestRunStatus); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot identify latest signal analysis: " + err.Error()})
		return
	}
	a.relationshipMu.Lock()
	cacheHit := latestRunStatus == "completed" && a.relationshipCacheValid && a.relationshipCacheRunID == latestRunID
	cachedRelationships := append([]signalRelationship(nil), a.relationshipCache...)
	a.relationshipMu.Unlock()
	skipEventLoad := cacheHit || latestRunStatus != "completed"

	rows, err := a.db.Query(`
		SELECT o.candidate_id, o.message_id, m.can_id, m.is_extended,
		       ts.protocol, sc.start_bit, sc.bit_length, sc.byte_order,
		       o.context_type, o.training_session_id, o.phase_key, o.reference_state,
		       o.sample_count, o.unique_values, o.minimum_value, o.maximum_value,
	       o.change_rate, o.value_counts_json,
		       o.transition_count, o.first_value, o.last_value,
		       o.leading_run_fraction, o.trailing_run_fraction,
		       o.transition_interval_count, o.mean_transition_interval_seconds,
		       o.stddev_transition_interval_seconds, o.transition_interval_cv,
		       o.minimum_transition_interval_seconds, o.maximum_transition_interval_seconds,
		       o.timing_valid,
		       CASE WHEN ? = 1 THEN '[]' ELSE o.transition_events_json END,
		       CASE WHEN ? = 1 THEN 1 ELSE o.transition_events_truncated END,
		       (SELECT COUNT(DISTINCT other.training_session_id)
		        FROM signal_context_observations other
		        WHERE other.run_id = o.run_id AND other.candidate_id = o.candidate_id
		          AND other.context_type = 'training'
		          AND other.reference_state = o.reference_state)
		FROM signal_context_observations o
		JOIN signal_candidates sc ON sc.id = o.candidate_id
		JOIN can_messages m ON m.id = o.message_id
		JOIN training_sessions ts ON ts.id = o.training_session_id
		WHERE o.run_id = ?
		ORDER BY o.message_id, o.candidate_id, o.context_type, o.training_session_id, o.source_phase_id
	`, boolToInt(skipEventLoad), boolToInt(skipEventLoad), latestRunID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read signal context: " + err.Error()})
		return
	}
	defer rows.Close()
	result := make([]signalContextObservation, 0)
	for rows.Next() {
		var item signalContextObservation
		var canID int64
		var extended int
		var valueCountsJSON string
		var timingValid int
		var transitionEventsJSON string
		var transitionEventsTruncated int
		if err := rows.Scan(&item.CandidateID, &item.MessageID, &canID, &extended,
			&item.Protocol, &item.StartBit, &item.BitLength, &item.ByteOrder, &item.ContextType,
			&item.TrainingSessionID, &item.PhaseKey, &item.ReferenceState,
			&item.SampleCount, &item.UniqueValues, &item.Minimum, &item.Maximum,
			&item.ChangeRate, &valueCountsJSON, &item.TransitionCount,
			&item.FirstValue, &item.LastValue, &item.LeadingRunFraction,
			&item.TrailingRunFraction, &item.TransitionIntervalCount,
			&item.MeanTransitionIntervalSeconds, &item.StdDevTransitionIntervalSeconds,
			&item.TransitionIntervalCV, &item.MinimumTransitionIntervalSeconds,
			&item.MaximumTransitionIntervalSeconds, &timingValid,
			&transitionEventsJSON, &transitionEventsTruncated, &item.SupportingSessions); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read signal context row: " + err.Error()})
			return
		}
		item.TimingValid = timingValid != 0
		item.TransitionEventsTruncated = transitionEventsTruncated != 0
		if err := json.Unmarshal([]byte(transitionEventsJSON), &item.TransitionEvents); err != nil {
			item.TransitionEvents = nil
			item.TransitionEventsTruncated = true
		}
		item.ValueCounts = rawJSONFromSQLiteText(valueCountsJSON)
		item.CANID = fmt.Sprintf("0x%X", canID)
		item.Format = "Standard"
		if extended != 0 { item.Format = "Extended" }
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading signal context: " + err.Error()})
		return
	}

	// Build a union of values across the baseline's repeated phases for each
	// candidate and ignition state, then compare each training phase against it.
	type baselineKey struct { candidateID int64; state string }
	baselineValues := make(map[baselineKey]map[string]struct{})
	trainingValueSets := make([]map[string]struct{}, len(result))
	for i, item := range result {
		counts := make(map[string]int)
		if err := json.Unmarshal(item.ValueCounts, &counts); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot decode stored signal value distribution"})
			return
		}
		values := make(map[string]struct{}, len(counts))
		for value := range counts { values[value] = struct{}{} }
		trainingValueSets[i] = values
		if item.ContextType == "baseline" {
			key := baselineKey{candidateID: item.CandidateID, state: item.ReferenceState}
			if baselineValues[key] == nil { baselineValues[key] = make(map[string]struct{}) }
			for value := range values { baselineValues[key][value] = struct{}{} }
		}
	}
	type phaseEvidenceKey struct {
		candidateID int64
		state string
		phaseKey string
	}
	phaseEvidence := make(map[phaseEvidenceKey][]binaryPhaseEvidence)
	for i, item := range result {
		if item.ContextType != "training" { continue }
		counts := make(map[string]int)
		if err := json.Unmarshal(item.ValueCounts, &counts); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot decode stored signal value distribution"})
			return
		}
		key := phaseEvidenceKey{candidateID: item.CandidateID, state: item.ReferenceState, phaseKey: item.PhaseKey}
		phaseEvidence[key] = append(phaseEvidence[key], binaryPhaseEvidence{
			SessionID: item.TrainingSessionID,
			PhaseKey: item.PhaseKey,
			SampleCount: item.SampleCount,
			ChangeRate: item.ChangeRate,
			TransitionCount: item.TransitionCount,
			FirstValue: item.FirstValue,
			LastValue: item.LastValue,
			LeadingRunFraction: item.LeadingRunFraction,
			TrailingRunFraction: item.TrailingRunFraction,
			Counts: parseValueCounts(counts),
		})
		_ = i
	}
	for i := range result {
		item := &result[i]
		key := baselineKey{candidateID: item.CandidateID, state: item.ReferenceState}
		reference := baselineValues[key]
		item.BaselineUniqueValues = len(reference)
		if item.ContextType == "training" {
			item.TestUniqueValues = len(trainingValueSets[i])
			for value := range trainingValueSets[i] {
				if _, exists := reference[value]; exists { item.SharedValues++ } else { item.NewValues++ }
			}
			phaseKey := phaseEvidenceKey{candidateID: item.CandidateID, state: item.ReferenceState, phaseKey: item.PhaseKey}
			assessment := assessBinaryPhaseEvidence(item.BitLength, parseStringValueSet(reference), phaseEvidence[phaseKey])
			item.SignalClassification = assessment.Classification
			item.ClassificationReason = assessment.Reason
			item.SupportingSessions = int64(assessment.SupportingSessions)
			item.ChangedSessions = assessment.ChangedSessions
			item.ConsistentSessions = assessment.ConsistentSessions
			item.EvidenceScore = assessment.EvidenceScore
		} else {
			item.SignalClassification = "baseline_reference"
			item.ClassificationReason = "Reference values from the saved vehicle baseline; not a vehicle-function finding."
		}
	}
	sequenceAssessments := assessSignalControlSequences(result)
	assessPeriodicTogglePatterns(result)
	pulseAssessments := assessMomentaryPulsePatterns(result)
	stateAssessments := assessMultiStateEncodings(result)
	for i := range result {
		item := &result[i]
		if item.ContextType != "training" { continue }
		if assessment, ok := sequenceAssessments[controlSequenceKey{CandidateID: item.CandidateID, Protocol: item.Protocol}]; ok {
			item.ControlSequenceClassification = assessment.Classification
			item.ControlSequenceReason = assessment.Reason
			item.ControlSequenceSupportingSessions = assessment.SupportingSessions
			item.ControlSequenceConfirmedSessions = assessment.ConfirmedSessions
			item.ControlSequenceRepetitions = assessment.Repetitions
			item.ControlSequenceScore = assessment.EvidenceScore
		}
		if assessment, ok := pulseAssessments[momentaryPulseKey{CandidateID:item.CandidateID, Protocol:item.Protocol}]; ok {
			item.MomentaryPulseClassification = assessment.Classification
			item.MomentaryPulseReason = assessment.Reason
			item.MomentaryPulseSupportingSessions = assessment.SupportingSessions
			item.MomentaryPulseConfirmedSessions = assessment.ConfirmedSessions
			item.MomentaryPulseDurationSeconds = assessment.PulseDurationSeconds
		}
		if assessment, ok := stateAssessments[item.CandidateID]; ok {
			item.StateEncodingClassification = assessment.Classification
			item.StateEncodingReason = assessment.Reason
			item.StateEncodingStateCount = assessment.StateCount
			item.StateEncodingSupportingProtocols = assessment.SupportingProtocols
			item.StateEncodingSupportingSessions = assessment.SupportingSessions
			item.StateEncodingStateMap = assessment.StateMap
		}
	}
	relationships := cachedRelationships
	if !cacheHit && latestRunStatus == "completed" {
		relationships = assessSignalRelationships(result)
		a.relationshipMu.Lock()
		a.relationshipCacheRunID = latestRunID
		a.relationshipCacheValid = true
		a.relationshipCache = append([]signalRelationship(nil), relationships...)
		a.relationshipMu.Unlock()
	}
	groups := discoverSignalGroups(relationships)
	attributions := assessSignalEventAttribution(result, relationships, groups)
	stateInterpretations := assessSignalStateInterpretations(result)
	writeJSON(w, http.StatusOK, map[string]any{
		"observations": result,
		"relationships": relationships,
		"groups": groups,
		"event_attributions": attributions,
		"state_interpretations": stateInterpretations,
		"vehicle_behaviour": assessVehicleBehaviourHypotheses(result, attributions, stateInterpretations, relationships, groups),
		"note": "Context observations and signal relationships are descriptive evidence, not vehicle-function identification or proof of causation. Baseline traffic is retained and never filtered. Supporting sessions count distinct completed training sessions.",
	})
}

func boolToInt(value bool) int {
	if value { return 1 }
	return 0
}

func assessPeriodicTogglePatterns(observations []signalContextObservation) {
	type sessionKey struct { candidateID int64; protocol string; sessionID int64 }
	type sessionPattern struct { periods map[string]float64 }
	patterns := make(map[sessionKey]*sessionPattern)
	for i := range observations {
		item := &observations[i]
		if item.ContextType != "training" || item.BitLength != 1 ||
			(!strings.HasSuffix(item.PhaseKey, "_observed_repeat_1") && !strings.HasSuffix(item.PhaseKey, "_observed_repeat_2")) {
			continue
		}
		if item.TimingValid && item.TransitionIntervalCount >= 4 &&
			item.MeanTransitionIntervalSeconds >= 0.1 && item.MeanTransitionIntervalSeconds <= 5 &&
			item.TransitionIntervalCV <= 0.20 &&
			item.MaximumTransitionIntervalSeconds <= item.MinimumTransitionIntervalSeconds*1.5 {
			item.PeriodicClassification = "periodic_toggle_candidate"
			item.PeriodicReason = "Repeated binary transitions have consistent real-time intervals in this observation phase. This identifies periodic behaviour, not the physical function."
			item.EstimatedCycleSeconds = item.MeanTransitionIntervalSeconds * 2
		}
		key := sessionKey{candidateID:item.CandidateID, protocol:item.Protocol, sessionID:item.TrainingSessionID}
		if patterns[key] == nil { patterns[key] = &sessionPattern{periods:make(map[string]float64)} }
		if item.PeriodicClassification == "periodic_toggle_candidate" {
			if strings.HasSuffix(item.PhaseKey, "_observed_repeat_1") { patterns[key].periods["repeat_1"] = item.EstimatedCycleSeconds }
			if strings.HasSuffix(item.PhaseKey, "_observed_repeat_2") { patterns[key].periods["repeat_2"] = item.EstimatedCycleSeconds }
		}
	}
	type aggregate struct { sessions []float64 }
	aggregates := make(map[string]*aggregate)
	for key, pattern := range patterns {
		first, firstOK := pattern.periods["repeat_1"]
		second, secondOK := pattern.periods["repeat_2"]
		if !firstOK || !secondOK { continue }
		mean := (first + second) / 2
		if math.Abs(first-second)/mean > 0.25 { continue }
		groupKey := fmt.Sprintf("%d|%s", key.candidateID, key.protocol)
		if aggregates[groupKey] == nil { aggregates[groupKey] = &aggregate{} }
		aggregates[groupKey].sessions = append(aggregates[groupKey].sessions, mean)
	}
	for i := range observations {
		item := &observations[i]
		if item.PeriodicClassification != "periodic_toggle_candidate" { continue }
		groupKey := fmt.Sprintf("%d|%s", item.CandidateID, item.Protocol)
		aggregate := aggregates[groupKey]
		if aggregate == nil { continue }
		item.PeriodicSupportingSessions = len(aggregate.sessions)
		if len(aggregate.sessions) >= 2 {
			var total float64
			for _, period := range aggregate.sessions { total += period }
			mean := total / float64(len(aggregate.sessions))
			consistent := true
			for _, period := range aggregate.sessions {
				if math.Abs(period-mean)/mean > 0.20 { consistent = false; break }
			}
			if consistent {
				item.PeriodicClassification = "repeatable_periodic_toggle"
				item.PeriodicReason = fmt.Sprintf("Both observed repetitions show a consistent toggle cycle, reproduced in %d independent training sessions. This is strong timing evidence, not a physical-function identification.", len(aggregate.sessions))
				item.EstimatedCycleSeconds = mean
			}
		}
	}
}

func parseStringValueSet(values map[string]struct{}) map[uint64]struct{} {
	result := make(map[uint64]struct{}, len(values))
	for value := range values {
		parsed, err := strconv.ParseUint(value, 10, 64)
		if err == nil { result[parsed] = struct{}{} }
	}
	return result
}
