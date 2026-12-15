package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV24 changes the active activity-session constraint from one
// session globally to one active session per CAN network. Historical sessions
// and all captured frame data remain untouched.
func migrateToV24(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin per-network activity-session migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`DROP INDEX IF EXISTS idx_activity_sessions_one_active`,
		`CREATE UNIQUE INDEX idx_activity_sessions_one_active_network
			ON activity_sessions(network_id) WHERE status = 'active'`,
	}
	for i, statement := range steps {
		if _, err := tx.Exec(statement); err != nil {
			return rollback(fmt.Errorf("per-network activity-session migration step %d: %w", i+1, err))
		}
	}
	if _, err := tx.Exec(
		`INSERT INTO schema_version(version, applied_at) VALUES (24, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 24: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit per-network activity-session migration: %w", err)
	}
	return nil
}
