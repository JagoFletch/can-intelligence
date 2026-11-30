package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV5(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}

	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`CREATE TABLE signal_analysis_runs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			status TEXT NOT NULL
				CHECK (status IN ('running', 'completed', 'failed')),
			started_at TEXT NOT NULL,
			completed_at TEXT,
			max_frame_id INTEGER NOT NULL DEFAULT 0,
			total_messages INTEGER NOT NULL DEFAULT 0,
			processed_messages INTEGER NOT NULL DEFAULT 0,
			error TEXT
		)`,

		`CREATE TABLE signal_analysis_message_state (
			run_id INTEGER NOT NULL,
			message_id INTEGER NOT NULL,
			status TEXT NOT NULL
				CHECK (status IN ('pending', 'running', 'completed', 'failed')),
			frame_count INTEGER NOT NULL DEFAULT 0,
			error TEXT,
			updated_at TEXT NOT NULL,
			PRIMARY KEY (run_id, message_id),
			FOREIGN KEY(run_id)
				REFERENCES signal_analysis_runs(id) ON DELETE CASCADE,
			FOREIGN KEY(message_id)
				REFERENCES can_messages(id) ON DELETE CASCADE
		)`,

		`CREATE INDEX idx_signal_analysis_message_state_status
			ON signal_analysis_message_state(run_id, status, message_id)`,

		`CREATE TABLE signal_candidates (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			run_id INTEGER NOT NULL,
			message_id INTEGER NOT NULL,
			start_bit INTEGER NOT NULL,
			bit_length INTEGER NOT NULL,
			byte_order TEXT NOT NULL,
			sample_count INTEGER NOT NULL,
			unique_values INTEGER NOT NULL,
			minimum_value INTEGER NOT NULL,
			maximum_value INTEGER NOT NULL,
			change_rate REAL NOT NULL,
			confidence REAL NOT NULL,
			created_at TEXT NOT NULL,
			UNIQUE(run_id, message_id, start_bit, bit_length, byte_order),
			FOREIGN KEY(run_id)
				REFERENCES signal_analysis_runs(id) ON DELETE CASCADE,
			FOREIGN KEY(message_id)
				REFERENCES can_messages(id) ON DELETE CASCADE
		)`,

		`CREATE INDEX idx_signal_candidates_run_message
			ON signal_candidates(run_id, message_id)`,

		`INSERT INTO schema_version(version, applied_at)
			VALUES (5, ?)`,
	}

	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.Exec(
				statement,
				time.Now().UTC().Format(time.RFC3339Nano),
			)
		} else {
			_, err = tx.Exec(statement)
		}

		if err != nil {
			return rollback(fmt.Errorf(
				"migration step %d failed: %w", i+1, err,
			))
		}
	}

	rows, err := tx.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		return rollback(fmt.Errorf("cannot check foreign keys: %w", err))
	}

	hasViolation := rows.Next()
	rowsErr := rows.Err()
	closeErr := rows.Close()

	if hasViolation {
		return rollback(fmt.Errorf("foreign-key violation during migration 5"))
	}
	if rowsErr != nil {
		return rollback(fmt.Errorf("foreign-key check failed: %w", rowsErr))
	}
	if closeErr != nil {
		return rollback(fmt.Errorf("cannot close foreign-key check: %w", closeErr))
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit migration: %w", err)
	}

	return nil
}
