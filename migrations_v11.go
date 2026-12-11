package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV11 stores real transition-interval measurements for signal
// observations. Existing frame timestamps and derived observations are kept.
func migrateToV11(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}
	steps := []string{
		`ALTER TABLE signal_context_observations ADD COLUMN transition_interval_count INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN mean_transition_interval_seconds REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN stddev_transition_interval_seconds REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN transition_interval_cv REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN minimum_transition_interval_seconds REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN maximum_transition_interval_seconds REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN timing_valid INTEGER NOT NULL DEFAULT 0`,
		`INSERT INTO schema_version(version, applied_at) VALUES (11, ?)`,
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
