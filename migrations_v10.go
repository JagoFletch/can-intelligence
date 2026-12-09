package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV10 versions analysis output so new engine capabilities can trigger
// one automatic rebuild of stale derived observations without touching frames.
func migrateToV10(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	if _, err := tx.Exec(`ALTER TABLE signal_analysis_runs ADD COLUMN engine_version INTEGER NOT NULL DEFAULT 1`); err != nil {
		return rollback(fmt.Errorf("cannot add analysis engine version: %w", err))
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (10, ?)`, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version: %w", err))
	}
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit migration: %w", err) }
	return nil
}
