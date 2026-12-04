package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV8 stores baseline- and exercise-context measurements separately
// from general signal discovery candidates. It never changes CAN frame data.
func migrateToV8(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`CREATE TABLE signal_context_observations (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			run_id INTEGER NOT NULL,
			candidate_id INTEGER NOT NULL,
			message_id INTEGER NOT NULL,
			context_type TEXT NOT NULL CHECK (context_type IN ('baseline', 'training')),
			source_phase_id INTEGER NOT NULL,
			training_session_id INTEGER NOT NULL,
			phase_key TEXT NOT NULL,
			reference_state TEXT NOT NULL,
			sample_count INTEGER NOT NULL,
			unique_values INTEGER NOT NULL,
			minimum_value INTEGER NOT NULL,
			maximum_value INTEGER NOT NULL,
			change_rate REAL NOT NULL,
			value_counts_json TEXT NOT NULL,
			created_at TEXT NOT NULL,
			UNIQUE(run_id, candidate_id, context_type, source_phase_id),
			FOREIGN KEY(run_id) REFERENCES signal_analysis_runs(id) ON DELETE CASCADE,
			FOREIGN KEY(candidate_id) REFERENCES signal_candidates(id) ON DELETE CASCADE,
			FOREIGN KEY(message_id) REFERENCES can_messages(id) ON DELETE CASCADE,
			FOREIGN KEY(source_phase_id) REFERENCES training_phases(id) ON DELETE CASCADE,
			FOREIGN KEY(training_session_id) REFERENCES training_sessions(id) ON DELETE CASCADE
		)`,
		`CREATE INDEX idx_signal_context_candidate_state
			ON signal_context_observations(run_id, candidate_id, reference_state, context_type)`,
		`CREATE INDEX idx_signal_context_session
			ON signal_context_observations(training_session_id, phase_key)`,
		`INSERT INTO schema_version(version, applied_at) VALUES (8, ?)`,
	}

	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.Exec(statement, time.Now().UTC().Format(time.RFC3339Nano))
		} else {
			_, err = tx.Exec(statement)
		}
		if err != nil {
			return rollback(fmt.Errorf("migration step %d failed: %w", i+1, err))
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit migration: %w", err)
	}
	return nil
}
