package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV6(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	steps := []string{
		"CREATE TABLE training_sessions (" +
			"id INTEGER PRIMARY KEY AUTOINCREMENT, protocol TEXT NOT NULL CHECK (protocol IN ('ignition','brake','accelerator')), " +
			"status TEXT NOT NULL CHECK (status IN ('running','completed','aborted','failed','interrupted')), " +
			"started_at TEXT NOT NULL, ended_at TEXT, capture_id INTEGER NOT NULL UNIQUE REFERENCES captures(id), " +
			"network_id INTEGER NOT NULL REFERENCES networks(id), interface TEXT NOT NULL, bitrate INTEGER, error TEXT)",
		"CREATE TABLE training_phases (" +
			"id INTEGER PRIMARY KEY AUTOINCREMENT, training_session_id INTEGER NOT NULL REFERENCES training_sessions(id) ON DELETE CASCADE, " +
			"sequence INTEGER NOT NULL, phase_key TEXT NOT NULL, label TEXT NOT NULL, instruction TEXT NOT NULL, " +
			"started_at TEXT NOT NULL, confirmed_at TEXT, ended_at TEXT, start_frame_id INTEGER NOT NULL DEFAULT 0, end_frame_id INTEGER, " +
			"UNIQUE(training_session_id,sequence), CHECK (end_frame_id IS NULL OR end_frame_id >= start_frame_id))",
		"CREATE INDEX idx_training_sessions_status ON training_sessions(status,id)",
		"CREATE INDEX idx_training_phases_session_sequence ON training_phases(training_session_id,sequence)",
		"INSERT INTO schema_version(version,applied_at) VALUES (6,?)",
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
	rows, err := tx.Query("PRAGMA foreign_key_check")
	if err != nil {
		return rollback(fmt.Errorf("cannot check foreign keys: %w", err))
	}
	hasViolation := rows.Next()
	rowsErr := rows.Err()
	closeErr := rows.Close()
	if hasViolation {
		return rollback(fmt.Errorf("foreign-key violation during migration 6"))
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
