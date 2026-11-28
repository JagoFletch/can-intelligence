package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV3(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}

	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`ALTER TABLE can_messages ADD COLUMN first_seen_ns INTEGER`,
		`ALTER TABLE can_messages ADD COLUMN last_seen_ns INTEGER`,

		`CREATE TABLE message_dlc_stats (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id INTEGER NOT NULL,
			dlc INTEGER NOT NULL CHECK (dlc BETWEEN 0 AND 8),
			frame_count INTEGER NOT NULL DEFAULT 0,
			first_seen TEXT,
			last_seen TEXT,
			UNIQUE(message_id, dlc),
			FOREIGN KEY(message_id)
				REFERENCES can_messages(id) ON DELETE CASCADE
		)`,

		`INSERT INTO schema_version(version, applied_at)
			VALUES (3, ?)`,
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

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit migration: %w", err)
	}

	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("cannot check foreign keys: %w", err)
	}
	defer rows.Close()

	if rows.Next() {
		return fmt.Errorf("foreign-key violation after migration 3")
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("foreign-key check failed: %w", err)
	}

	return nil
}
