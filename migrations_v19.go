package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV19(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin activity-window migration: %w", err)
	}
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	if _, err := tx.Exec(`ALTER TABLE activity_sessions
		ADD COLUMN activity_start_frame_id INTEGER NOT NULL DEFAULT 0`); err != nil {
		return rollback(fmt.Errorf("cannot add activity window boundary: %w", err))
	}
	if _, err := tx.Exec(`UPDATE activity_sessions
		SET activity_start_frame_id = start_frame_id`); err != nil {
		return rollback(fmt.Errorf("cannot initialise activity window boundaries: %w", err))
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (19, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 19: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit activity-window migration: %w", err)
	}
	return nil
}
