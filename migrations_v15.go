package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV15 adds persistent investigation windows. These windows only mark
// ranges in the continuously captured raw frame stream; they never control the
// receiver or create a separate capture process.
func migrateToV15(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin activity-session migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`CREATE TABLE activity_sessions (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			interface TEXT NOT NULL,
			capture_id_started INTEGER NOT NULL,
			started_at TEXT NOT NULL,
			ended_at TEXT,
			start_frame_id INTEGER NOT NULL CHECK(start_frame_id > 0),
			end_frame_id INTEGER,
			status TEXT NOT NULL CHECK(status IN ('active', 'completed', 'interrupted')),
			CHECK (
				(status = 'active' AND ended_at IS NULL AND end_frame_id IS NULL)
				OR
				(status IN ('completed', 'interrupted') AND ended_at IS NOT NULL AND end_frame_id IS NOT NULL)
			)
		)`,
		`CREATE UNIQUE INDEX idx_activity_sessions_one_active
			ON activity_sessions(status) WHERE status = 'active'`,
		`CREATE INDEX idx_activity_sessions_history
			ON activity_sessions(started_at DESC, id DESC)`,
	}
	for i, statement := range steps {
		if _, err := tx.Exec(statement); err != nil {
			return rollback(fmt.Errorf("activity-session migration step %d: %w", i+1, err))
		}
	}
	if _, err := tx.Exec(
		`INSERT INTO schema_version(version, applied_at) VALUES (15, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 15: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit activity-session migration: %w", err)
	}
	return nil
}
