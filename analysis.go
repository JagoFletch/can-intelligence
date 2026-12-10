package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"sync"
	"strings"
	"time"
)

const currentSignalAnalysisEngineVersion = 7

type SignalAnalysisManager struct {
	db     *sql.DB
	reader *sql.DB
	mu     sync.Mutex
	active bool
}

type SignalAnalysisStatus struct {
	ID                int64   `json:"id"`
	Status            string  `json:"status"`
	StartedAt         string  `json:"started_at"`
	CompletedAt       string  `json:"completed_at"`
	MaxFrameID        int64   `json:"max_frame_id"`
	TotalMessages     int64   `json:"total_messages"`
	ProcessedMessages int64   `json:"processed_messages"`
	CandidateCount    int64   `json:"candidate_count"`
	Progress          float64 `json:"progress"`
	Error             string  `json:"error"`
}

type storedSignalCandidate struct {
	MessageID    int64   `json:"message_id"`
	NetworkName  string  `json:"network_name"`
	CANID        string  `json:"can_id"`
	Format       string  `json:"format"`
	StartBit     int     `json:"start_bit"`
	BitLength    int     `json:"bit_length"`
	ByteOrder    string  `json:"byte_order"`
	Samples      int64   `json:"samples"`
	UniqueValues int     `json:"unique_values"`
	Minimum      uint64  `json:"minimum"`
	Maximum      uint64  `json:"maximum"`
	ChangeRate   float64 `json:"change_rate"`
	Confidence   float64 `json:"confidence"`
}

func NewSignalAnalysisManager(db, reader *sql.DB) *SignalAnalysisManager {
	return &SignalAnalysisManager{db: db, reader: reader}
}

// Resume restarts the most recent interrupted run. A message interrupted in
// progress is safely repeated from its beginning; completed messages are kept.
func (m *SignalAnalysisManager) Resume() error {
	var runID int64
	var runningEngine int
	err := m.db.QueryRow(`
		SELECT id, engine_version FROM signal_analysis_runs
		WHERE status = 'running'
		ORDER BY id DESC LIMIT 1
	`).Scan(&runID, &runningEngine)
	if err == nil && runningEngine >= currentSignalAnalysisEngineVersion {
		return m.launch(runID)
	}
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("cannot find interrupted analysis: %w", err)
	}
	if err == nil {
		// Do not resume a partially completed run produced by older analysis
		// logic: its completed messages would retain stale derived results.
		_, updateErr := m.db.Exec(`
			UPDATE signal_analysis_runs
			SET status = 'failed', completed_at = ?,
			    error = 'Superseded by a newer signal analysis engine'
			WHERE id = ? AND status = 'running'
		`, time.Now().UTC().Format(time.RFC3339Nano), runID)
		if updateErr != nil { return fmt.Errorf("cannot supersede stale analysis run: %w", updateErr) }
	}

	// Rebuild older derived results once when a baseline is available.
	baseline, err := latestVehicleBaseline(m.db)
	if err != nil { return fmt.Errorf("cannot check baseline for analysis refresh: %w", err) }
	if baseline == nil { return nil }
	var engineVersion int
	err = m.db.QueryRow(`SELECT engine_version FROM signal_analysis_runs ORDER BY id DESC LIMIT 1`).Scan(&engineVersion)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("cannot read previous analysis engine version: %w", err)
	}
	if err == sql.ErrNoRows { engineVersion = 0 }
	if engineVersion < currentSignalAnalysisEngineVersion {
		if _, err := m.Start(); err != nil {
			return fmt.Errorf("cannot rebuild stale signal analysis: %w", err)
		}
	}
	return nil
}

// EnsureFresh starts analysis automatically when the saved evidence has moved
// beyond the latest completed run. It deliberately avoids rerunning while a
// run is active or after a failed run, preventing an expensive retry loop.
func (m *SignalAnalysisManager) EnsureFresh() error {
	m.mu.Lock()
	active := m.active
	m.mu.Unlock()
	if active {
		return nil
	}

	var runID, totalMessages int64
	var status, startedAt string
	err := m.db.QueryRow(`
		SELECT id, status, started_at, total_messages
		FROM signal_analysis_runs
		ORDER BY id DESC LIMIT 1
	`).Scan(&runID, &status, &startedAt, &totalMessages)
	if err == sql.ErrNoRows {
		baseline, baselineErr := latestVehicleBaseline(m.db)
		if baselineErr != nil {
			return fmt.Errorf("cannot check baseline before automatic analysis: %w", baselineErr)
		}
		if baseline == nil {
			return nil
		}
		_, startErr := m.Start()
		if startErr != nil && !strings.Contains(startErr.Error(), "already running") {
			return startErr
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot inspect latest signal analysis: %w", err)
	}
	if status != "completed" {
		return nil
	}

	var currentMessages, newerCompletedTraining int64
	if err := m.db.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&currentMessages); err != nil {
		return fmt.Errorf("cannot count current CAN messages: %w", err)
	}
	if err := m.db.QueryRow(`
		SELECT COUNT(*) FROM training_sessions
		WHERE status = 'completed' AND completed_at > ?
	`, startedAt).Scan(&newerCompletedTraining); err != nil {
		return fmt.Errorf("cannot check for new completed training evidence: %w", err)
	}
	if currentMessages <= totalMessages && newerCompletedTraining == 0 {
		return nil
	}

	_, err = m.Start()
	if err != nil && !strings.Contains(err.Error(), "already running") {
		return err
	}
	return nil
}

func (m *SignalAnalysisManager) Start() (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active {
		return 0, fmt.Errorf("signal analysis is already running")
	}

	var existing int
	if err := m.db.QueryRow(`
		SELECT COUNT(*) FROM signal_analysis_runs WHERE status = 'running'
	`).Scan(&existing); err != nil {
		return 0, fmt.Errorf("cannot check existing analysis: %w", err)
	}
	if existing != 0 {
		return 0, fmt.Errorf("an unfinished analysis run already exists; it will resume automatically")
	}

	tx, err := m.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("cannot begin analysis run: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var maxFrameID int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM can_frames`).Scan(&maxFrameID); err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("cannot establish analysis frame snapshot: %w", err)
	}
	var total int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&total); err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("cannot count discovered messages: %w", err)
	}
	result, err := tx.Exec(`
		INSERT INTO signal_analysis_runs
			(status, started_at, max_frame_id, total_messages, engine_version)
		VALUES ('running', ?, ?, ?, ?)
	`, now, maxFrameID, total, currentSignalAnalysisEngineVersion)
	if err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("cannot create analysis run: %w", err)
	}
	runID, err := result.LastInsertId()
	if err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("cannot read analysis run ID: %w", err)
	}
	if _, err := tx.Exec(`
		INSERT INTO signal_analysis_message_state
			(run_id, message_id, status, updated_at)
		SELECT ?, id, 'pending', ? FROM can_messages
	`, runID, now); err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("cannot queue discovered messages: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("cannot commit analysis run: %w", err)
	}

	m.active = true
	go m.run(runID)
	return runID, nil
}

func (m *SignalAnalysisManager) launch(runID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active {
		return nil
	}
	m.active = true
	go m.run(runID)
	return nil
}

func (m *SignalAnalysisManager) run(runID int64) {
	defer func() {
		m.mu.Lock()
		m.active = false
		m.mu.Unlock()
	}()

	_, _ = m.db.Exec(`
		UPDATE signal_analysis_message_state
		SET status = 'pending', error = NULL, updated_at = ?
		WHERE run_id = ? AND status = 'running'
	`, time.Now().UTC().Format(time.RFC3339Nano), runID)

	for {
		var messageID int64
		err := m.db.QueryRow(`
			SELECT message_id FROM signal_analysis_message_state
			WHERE run_id = ? AND status = 'pending'
			ORDER BY message_id LIMIT 1
		`, runID).Scan(&messageID)
		if err == sql.ErrNoRows {
			break
		}
		if err != nil {
			m.failRun(runID, err)
			return
		}
		if err := m.processMessage(runID, messageID); err != nil {
			m.failRun(runID, err)
			return
		}
	}

	var failed, processed int64
	if err := m.db.QueryRow(`
		SELECT
			COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status IN ('completed', 'failed') THEN 1 ELSE 0 END), 0)
		FROM signal_analysis_message_state
		WHERE run_id = ?
	`, runID).Scan(&failed, &processed); err != nil {
		m.failRun(runID, err)
		return
	}
	status := "completed"
	var runError any
	if failed > 0 {
		status = "failed"
		runError = fmt.Sprintf("%d message analyses failed", failed)
	}
	_, err := m.db.Exec(`
		UPDATE signal_analysis_runs
		SET status = ?, completed_at = ?, error = ?, processed_messages = ?
		WHERE id = ?
	`, status, time.Now().UTC().Format(time.RFC3339Nano), runError, processed, runID)
	if err != nil {
		m.failRun(runID, err)
	}
}

func (m *SignalAnalysisManager) failRun(runID int64, cause error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, _ = m.db.Exec(`
		UPDATE signal_analysis_message_state
		SET status = 'failed', error = ?, updated_at = ?
		WHERE run_id = ? AND status = 'running'
	`, cause.Error(), now, runID)
	_, _ = m.db.Exec(`
		UPDATE signal_analysis_runs
		SET status = 'failed', completed_at = ?, error = ?,
		    processed_messages = (
				SELECT COUNT(*) FROM signal_analysis_message_state
				WHERE run_id = ? AND status IN ('completed', 'failed')
		    )
		WHERE id = ?
	`, now, cause.Error(), runID, runID)
}

func (m *SignalAnalysisManager) processMessage(runID, messageID int64) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := m.db.Exec(`
		UPDATE signal_analysis_message_state
		SET status = 'running', error = NULL, updated_at = ?
		WHERE run_id = ? AND message_id = ? AND status = 'pending'
	`, now, runID, messageID); err != nil {
		return fmt.Errorf("cannot mark message %d as running: %w", messageID, err)
	}

	var maxFrameID int64
	if err := m.db.QueryRow(`
		SELECT max_frame_id FROM signal_analysis_runs WHERE id = ?
	`, runID).Scan(&maxFrameID); err != nil {
		return fmt.Errorf("cannot read analysis snapshot: %w", err)
	}

	// Choose the dominant DLC inside this run's frame snapshot. The live
	// catalogue can continue changing while analysis is in progress.
	var dlc int
	err := m.reader.QueryRow(`
		SELECT f.dlc
		FROM can_frames f
		JOIN captures c ON c.id = f.capture_id
		JOIN can_messages m
		  ON m.network_id = c.network_id
		 AND m.can_id = f.can_id
		 AND m.is_extended = f.is_extended
		WHERE m.id = ?
		  AND f.id <= ?
		  AND f.is_remote = 0
		  AND f.is_error = 0
		  AND f.dlc BETWEEN 1 AND 8
		GROUP BY f.dlc
		ORDER BY COUNT(*) DESC, f.dlc
		LIMIT 1
	`, messageID, maxFrameID).Scan(&dlc)
	if err == sql.ErrNoRows {
		return m.completeEmptyMessage(runID, messageID, 0)
	}
	if err != nil {
		return fmt.Errorf("cannot determine dominant DLC for message %d: %w", messageID, err)
	}

	rows, err := m.reader.QueryContext(context.Background(), `
		SELECT f.data
		FROM can_frames f
		JOIN captures c ON c.id = f.capture_id
		JOIN can_messages m
		  ON m.network_id = c.network_id
		 AND m.can_id = f.can_id
		 AND m.is_extended = f.is_extended
		WHERE m.id = ?
		  AND f.id <= ?
		  AND f.dlc = ?
		  AND f.is_remote = 0
		  AND f.is_error = 0
		ORDER BY f.id
	`, messageID, maxFrameID, dlc)
	if err != nil {
		return fmt.Errorf("cannot read frames for message %d: %w", messageID, err)
	}
	samples := make([]signalSample, 0)
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			_ = rows.Close()
			return fmt.Errorf("cannot read frame payload for message %d: %w", messageID, err)
		}
		samples = append(samples, signalSample{Data: data})
	}
	rowsErr := rows.Err()
	closeErr := rows.Close()
	if rowsErr != nil {
		return fmt.Errorf("cannot finish reading frames for message %d: %w", messageID, rowsErr)
	}
	if closeErr != nil {
		return fmt.Errorf("cannot close frame query for message %d: %w", messageID, closeErr)
	}

	candidates := analyseSignalSamples(samples)
	tx, err := m.db.Begin()
	if err != nil {
		return fmt.Errorf("cannot save analysis for message %d: %w", messageID, err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}
	if _, err := tx.Exec(`
		DELETE FROM signal_candidates WHERE run_id = ? AND message_id = ?
	`, runID, messageID); err != nil {
		return rollback(err)
	}
	createdAt := time.Now().UTC().Format(time.RFC3339Nano)
	contextCandidates := make([]signalContextCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		result, err := tx.Exec(`
			INSERT INTO signal_candidates (
				run_id, message_id, start_bit, bit_length, byte_order,
				sample_count, unique_values, minimum_value, maximum_value,
				change_rate, confidence, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, runID, messageID, candidate.StartBit, candidate.BitLength,
			candidate.ByteOrder, candidate.Samples, candidate.UniqueValues,
			candidate.Minimum, candidate.Maximum, candidate.ChangeRate,
			candidate.Confidence, createdAt)
		if err != nil {
			return rollback(fmt.Errorf("cannot save signal candidate: %w", err))
		}
		candidateID, err := result.LastInsertId()
		if err != nil {
			return rollback(fmt.Errorf("cannot read signal candidate ID: %w", err))
		}
		contextCandidates = append(contextCandidates, signalContextCandidate{
			id: candidateID, signalCandidate: candidate,
		})
	}
	if err := saveSignalContextObservations(tx, m.reader, runID, messageID, contextCandidates, createdAt); err != nil {
		return rollback(fmt.Errorf("cannot analyse baseline and exercise context for message %d: %w", messageID, err))
	}
	if _, err := tx.Exec(`
		UPDATE signal_analysis_message_state
		SET status = 'completed', frame_count = ?, error = NULL, updated_at = ?
		WHERE run_id = ? AND message_id = ?
	`, len(samples), createdAt, runID, messageID); err != nil {
		return rollback(err)
	}
	if _, err := tx.Exec(`
		UPDATE signal_analysis_runs
		SET processed_messages = (
			SELECT COUNT(*) FROM signal_analysis_message_state
			WHERE run_id = ? AND status = 'completed'
		)
		WHERE id = ?
	`, runID, runID); err != nil {
		return rollback(err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit message %d analysis: %w", messageID, err)
	}
	return nil
}

func (m *SignalAnalysisManager) completeEmptyMessage(runID, messageID int64, frameCount int) error {
	_, err := m.db.Exec(`
		UPDATE signal_analysis_message_state
		SET status = 'completed', frame_count = ?, updated_at = ?
		WHERE run_id = ? AND message_id = ?
	`, frameCount, time.Now().UTC().Format(time.RFC3339Nano), runID, messageID)
	if err != nil {
		return fmt.Errorf("cannot complete empty message %d: %w", messageID, err)
	}
	_, err = m.db.Exec(`
		UPDATE signal_analysis_runs
		SET processed_messages = (
			SELECT COUNT(*) FROM signal_analysis_message_state
			WHERE run_id = ? AND status = 'completed'
		)
		WHERE id = ?
	`, runID, runID)
	return err
}

func (m *SignalAnalysisManager) Status() (SignalAnalysisStatus, error) {
	var result SignalAnalysisStatus
	err := m.db.QueryRow(`
		SELECT id, status, started_at, COALESCE(completed_at, ''),
		       max_frame_id, total_messages, processed_messages,
		       COALESCE(error, '')
		FROM signal_analysis_runs
		ORDER BY id DESC LIMIT 1
	`).Scan(&result.ID, &result.Status, &result.StartedAt,
		&result.CompletedAt, &result.MaxFrameID, &result.TotalMessages,
		&result.ProcessedMessages, &result.Error)
	if err == sql.ErrNoRows {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if result.TotalMessages > 0 {
		result.Progress = float64(result.ProcessedMessages) / float64(result.TotalMessages) * 100
	} else if result.Status == "completed" {
		result.Progress = 100
	}
	if err := m.db.QueryRow(`
		SELECT COUNT(*) FROM signal_candidates WHERE run_id = ?
	`, result.ID).Scan(&result.CandidateCount); err != nil {
		return result, err
	}
	return result, nil
}

func (m *SignalAnalysisManager) Candidates(limit int) ([]storedSignalCandidate, error) {
	rows, err := m.db.Query(`
		SELECT sc.message_id, COALESCE(n.name, ''), m.can_id, m.is_extended,
		       sc.start_bit, sc.bit_length, sc.byte_order, sc.sample_count,
		       sc.unique_values, sc.minimum_value, sc.maximum_value,
		       sc.change_rate, sc.confidence
		FROM signal_candidates sc
		JOIN can_messages m ON m.id = sc.message_id
		LEFT JOIN networks n ON n.id = m.network_id
		WHERE sc.run_id = (SELECT MAX(id) FROM signal_analysis_runs)
		ORDER BY sc.confidence DESC, sc.sample_count DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]storedSignalCandidate, 0)
	for rows.Next() {
		var item storedSignalCandidate
		var canID int64
		var extended int
		if err := rows.Scan(&item.MessageID, &item.NetworkName, &canID,
			&extended, &item.StartBit, &item.BitLength, &item.ByteOrder,
			&item.Samples, &item.UniqueValues, &item.Minimum, &item.Maximum,
			&item.ChangeRate, &item.Confidence); err != nil {
			return nil, err
		}
		item.CANID = fmt.Sprintf("0x%X", canID)
		item.Format = "Standard"
		if extended != 0 {
			item.Format = "Extended"
		}
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (a *App) handleAnalysisStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	runID, err := a.analysis.Start()
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"success": true, "run_id": runID})
}

func (a *App) handleAnalysisStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	status, err := a.analysis.Status()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (a *App) handleSignalCandidates(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	candidates, err := a.analysis.Candidates(200)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"candidates": candidates})
}
