package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV4(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}

	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`CREATE TABLE bitrate_sweeps (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			status TEXT NOT NULL
				CHECK (status IN ('running', 'completed', 'failed')),
			started_at TEXT NOT NULL,
			completed_at TEXT,
			error TEXT
		)`,

		`CREATE TABLE bitrate_sweep_results (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			sweep_id INTEGER NOT NULL,
			bitrate INTEGER NOT NULL,
			started_at TEXT NOT NULL,
			duration_ms INTEGER NOT NULL DEFAULT 0,
			frames_received INTEGER NOT NULL DEFAULT 0,
			interface_details TEXT,
			statistics TEXT,
			error TEXT,
			UNIQUE(sweep_id, bitrate),
			FOREIGN KEY(sweep_id)
				REFERENCES bitrate_sweeps(id) ON DELETE CASCADE
		)`,

		`CREATE INDEX idx_bitrate_sweep_results_sweep
			ON bitrate_sweep_results(sweep_id)`,

		`INSERT INTO schema_version(version, applied_at)
			VALUES (4, ?)`,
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

	// Check foreign keys before committing so any failure can roll back.
	rows, err := tx.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		return rollback(fmt.Errorf("cannot check foreign keys: %w", err))
	}

	hasViolation := rows.Next()
	rowsErr := rows.Err()
	closeErr := rows.Close()

	if hasViolation {
		return rollback(fmt.Errorf("foreign-key violation during migration 4"))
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
