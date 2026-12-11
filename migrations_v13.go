package main

import (
	"database/sql"
	"fmt"
	"time"
)

func migrateToV13(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil { return fmt.Errorf("cannot begin signal activity exclusion migration: %w", err) }
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	_, err = tx.Exec(`CREATE TABLE signal_activity_hidden (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		network_id INTEGER NOT NULL,
		can_id INTEGER NOT NULL,
		is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
		start_bit INTEGER NOT NULL,
		bit_length INTEGER NOT NULL,
		byte_order TEXT NOT NULL,
		hidden_at TEXT NOT NULL,
		UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
	)`)
	if err != nil { return rollback(fmt.Errorf("cannot create hidden signal table: %w", err)) }
	if _, err = tx.Exec(`CREATE INDEX idx_signal_activity_hidden_can_id ON signal_activity_hidden(can_id, is_extended)`); err != nil {
		return rollback(fmt.Errorf("cannot index hidden signals: %w", err))
	}
	if _, err = tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (13, ?)`,time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 13: %w", err))
	}
	return tx.Commit()
}
