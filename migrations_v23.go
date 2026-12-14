package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV23(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin signal definition migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	steps := []string{
		`ALTER TABLE manual_field_discoveries ADD COLUMN signal_type TEXT NOT NULL DEFAULT 'unsigned'`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN signed INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN value_map TEXT NOT NULL DEFAULT '{}'`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN scale REAL NOT NULL DEFAULT 1`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN offset REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN unit TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN minimum REAL`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN maximum REAL`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN confidence REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE manual_field_discoveries ADD COLUMN status TEXT NOT NULL DEFAULT 'provisional'`,
		`INSERT INTO schema_version(version, applied_at) VALUES (23, ?)`,
	}
	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.Exec(statement, time.Now().UTC().Format(time.RFC3339Nano))
		} else {
			_, err = tx.Exec(statement)
		}
		if err != nil { return rollback(fmt.Errorf("migration step %d: %w", i+1, err)) }
	}
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit signal definition migration: %w", err) }
	return nil
}
