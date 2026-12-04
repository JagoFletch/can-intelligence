package main

import (
	"fmt"
	"time"
)

type trainingPhaseClock struct {
	sequence int
	started  time.Time
}

// setPhaseClock records a process-local monotonic start time. time.Now carries
// Go's monotonic component; it is deliberately never serialised to the database.
func (m *TrainingManager) setPhaseClock(sessionID int64, sequence int, started time.Time) {
	m.clockMu.Lock()
	defer m.clockMu.Unlock()
	if m.phaseClocks == nil {
		m.phaseClocks = make(map[int64]trainingPhaseClock)
	}
	m.phaseClocks[sessionID] = trainingPhaseClock{sequence: sequence, started: started}
}

func (m *TrainingManager) phaseClock(sessionID int64, sequence int) (time.Time, bool) {
	m.clockMu.Lock()
	defer m.clockMu.Unlock()
	clock, ok := m.phaseClocks[sessionID]
	if !ok || clock.sequence != sequence {
		return time.Time{}, false
	}
	return clock.started, true
}

func (m *TrainingManager) requirePhaseElapsed(sessionID int64, sequence int, _ string, durationSeconds int) error {
	started, ok := m.phaseClock(sessionID, sequence)
	if !ok {
		return fmt.Errorf("monotonic phase timer is unavailable; this session must not be resumed after an application restart")
	}
	remaining := time.Duration(durationSeconds)*time.Second - time.Since(started)
	if remaining > 0 {
		return fmt.Errorf("this phase is still recording; please wait %d more second(s)", int((remaining+time.Second-1)/time.Second))
	}
	return nil
}

func (m *TrainingManager) phaseRemaining(sessionID int64, sequence, durationSeconds int, wallStart time.Time) time.Duration {
	// Active sessions created by this process use monotonic time. The wall-clock
	// fallback is only for read-only status rendering in tests or legacy callers;
	// startup recovery marks persisted running sessions interrupted before serving.
	if started, ok := m.phaseClock(sessionID, sequence); ok {
		remaining := time.Duration(durationSeconds)*time.Second - time.Since(started)
		if remaining > 0 {
			return remaining
		}
		return 0
	}
	remaining := time.Until(wallStart.Add(time.Duration(durationSeconds) * time.Second))
	if remaining < 0 {
		return 0
	}
	return remaining
}

func (m *TrainingManager) advancePhase(sessionID int64) error {
	err := advanceTrainingPhaseWithCheck(m.db, sessionID, func(sequence int, startedAt string, durationSeconds int) error {
		return m.requirePhaseElapsed(sessionID, sequence, startedAt, durationSeconds)
	})
	if err != nil {
		return err
	}
	var sequence int
	if err := m.db.QueryRow("SELECT sequence FROM training_phases WHERE training_session_id = ? AND ended_at IS NULL ORDER BY sequence DESC LIMIT 1", sessionID).Scan(&sequence); err != nil {
		return err
	}
	m.setPhaseClock(sessionID, sequence, time.Now())
	return nil
}

func (m *TrainingManager) finishSession(sessionID int64, finalStatus, reason string) error {
	err := finishTrainingSessionWithCheck(m.db, sessionID, finalStatus, reason, func(sequence int, startedAt string, durationSeconds int) error {
		return m.requirePhaseElapsed(sessionID, sequence, startedAt, durationSeconds)
	})
	if err == nil {
		m.clockMu.Lock()
		delete(m.phaseClocks, sessionID)
		m.clockMu.Unlock()
	}
	return err
}
