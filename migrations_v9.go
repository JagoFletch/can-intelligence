package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV9 adds ordered temporal measurements to each signal's phase
// observation. Existing CAN frames and prior observations remain untouched.
func migrateToV9(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	steps := []string{
		`ALTER TABLE signal_context_observations ADD COLUMN transition_count INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN first_value INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN last_value INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN leading_run_fraction REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE signal_context_observations ADD COLUMN trailing_run_fraction REAL NOT NULL DEFAULT 0`,
		`INSERT INTO schema_version(version, applied_at) VALUES (9, ?)`,
	}
	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.Exec(statement, time.Now().UTC().Format(time.RFC3339Nano))
		} else { _, err = tx.Exec(statement) }
		if err != nil { return rollback(fmt.Errorf("migration step %d failed: %w", i+1, err)) }
	}
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit migration: %w", err) }
	return nil
}
