package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV16 introduces a clean, session-independent store for exclusions
// explicitly selected by the user at byte or bit granularity. Legacy v14
// records remain untouched for historical review.
func migrateToV16(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin manual background-noise migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}
	statements := []string{
		`CREATE TABLE activity_background_noise (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			can_id INTEGER NOT NULL,
			is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
			start_bit INTEGER NOT NULL CHECK(start_bit >= 0 AND start_bit < 64),
			bit_length INTEGER NOT NULL CHECK(bit_length IN (1,8)),
			byte_order TEXT NOT NULL CHECK(byte_order = 'little_endian'),
			marked_at TEXT NOT NULL,
			source_session_id INTEGER NOT NULL,
			UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
		)`,
		`CREATE INDEX idx_activity_background_noise_message
			ON activity_background_noise(network_id, can_id, is_extended)`,
	}
	for i, statement := range statements {
		if _, err := tx.Exec(statement); err != nil {
			return rollback(fmt.Errorf("manual background-noise migration step %d: %w", i+1, err))
		}
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (16, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 16: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit manual background-noise migration: %w", err)
	}
	return nil
}
