package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV18(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin field discovery migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	_, err = tx.Exec(`CREATE TABLE manual_field_discoveries (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		network_id INTEGER NOT NULL,
		can_id INTEGER NOT NULL CHECK(can_id >= 0 AND can_id <= 536870911),
		is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
		start_bit INTEGER NOT NULL CHECK(start_bit >= 0 AND start_bit < 64),
		bit_length INTEGER NOT NULL CHECK(bit_length IN (1,8)),
		byte_order TEXT NOT NULL CHECK(byte_order = 'little_endian'),
		name TEXT NOT NULL CHECK(length(trim(name)) > 0),
		category TEXT NOT NULL CHECK(length(trim(category)) > 0),
		description TEXT NOT NULL DEFAULT '',
		source_session_id INTEGER NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
	)`)
	if err != nil { return rollback(fmt.Errorf("cannot create manual field discoveries: %w", err)) }
	if _, err := tx.Exec(`CREATE INDEX idx_manual_field_discoveries_category ON manual_field_discoveries(category, name)`); err != nil {
		return rollback(fmt.Errorf("cannot index manual field discoveries: %w", err))
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (18, ?)`, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 18: %w", err))
	}
	if err := tx.Commit(); err != nil { return fmt.Errorf("cannot commit field discovery migration: %w", err) }
	return nil
}
