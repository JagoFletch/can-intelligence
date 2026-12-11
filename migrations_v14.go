package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV14 stores user-confirmed background-noise signal identities.
// Raw CAN frames and analysis evidence are deliberately left untouched.
func migrateToV14(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin background-noise migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	_, err = tx.Exec(`
		CREATE TABLE signal_activity_background_noise (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			can_id INTEGER NOT NULL,
			is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
			start_bit INTEGER NOT NULL,
			bit_length INTEGER NOT NULL,
			byte_order TEXT NOT NULL,
			marked_at TEXT NOT NULL,
			source_run_id INTEGER NOT NULL,
			source_start_frame_id INTEGER NOT NULL,
			source_end_frame_id INTEGER NOT NULL,
			UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
		)`)
	if err != nil { return rollback(fmt.Errorf("cannot create background-noise table: %w", err)) }
	_, err = tx.Exec(`CREATE INDEX idx_signal_activity_background_noise_can_id
		ON signal_activity_background_noise(can_id, is_extended)`)
	if err != nil { return rollback(fmt.Errorf("cannot index background-noise signals: %w", err)) }
	_, err = tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (14, ?)`, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil { return rollback(fmt.Errorf("cannot record schema version 14: %w", err)) }
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit background-noise migration: %w", err) }
	return nil
}
