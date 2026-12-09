package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV12 retains timestamped signal transitions so relationships between
// different CAN messages can be assessed without rereading or altering raw frames.
func migrateToV12(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	if _, err := tx.Exec(`ALTER TABLE signal_context_observations ADD COLUMN transition_events_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
		return rollback(fmt.Errorf("cannot add transition event history: %w", err))
	}
	if _, err := tx.Exec(`ALTER TABLE signal_context_observations ADD COLUMN transition_events_truncated INTEGER NOT NULL DEFAULT 0`); err != nil {
		return rollback(fmt.Errorf("cannot add transition event truncation marker: %w", err))
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (12, ?)`, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version: %w", err))
	}
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit migration: %w", err) }
	return nil
}
