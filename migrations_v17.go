package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV17 stores message-level names and categories entered by the user.
// It is deliberately separate from the automatically maintained CAN catalogue.
func migrateToV17(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin manual message-discovery migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}
	_, err = tx.Exec(`CREATE TABLE manual_message_discoveries (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		network_id INTEGER NOT NULL,
		can_id INTEGER NOT NULL CHECK(can_id >= 0 AND can_id <= 536870911),
		is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
		name TEXT NOT NULL CHECK(length(trim(name)) > 0),
		category TEXT NOT NULL CHECK(length(trim(category)) > 0),
		description TEXT NOT NULL DEFAULT '',
		source_session_id INTEGER NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		UNIQUE(network_id, can_id, is_extended)
	)`)
	if err != nil {
		return rollback(fmt.Errorf("cannot create manual message discoveries: %w", err))
	}
	if _, err := tx.Exec(`CREATE INDEX idx_manual_message_discoveries_category
		ON manual_message_discoveries(category, name)`); err != nil {
		return rollback(fmt.Errorf("cannot index manual message discoveries: %w", err))
	}
	if _, err := tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (17, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 17: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit manual message-discovery migration: %w", err)
	}
	return nil
}
