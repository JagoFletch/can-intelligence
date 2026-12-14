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
		`CREATE TABLE manual_field_discoveries_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			can_id INTEGER NOT NULL CHECK(can_id >= 0 AND can_id <= 536870911),
			is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
			start_bit INTEGER NOT NULL CHECK(start_bit >= 0 AND start_bit < 64),
			bit_length INTEGER NOT NULL CHECK(bit_length >= 1 AND bit_length <= 64),
			byte_order TEXT NOT NULL CHECK(byte_order = 'little_endian'),
			name TEXT NOT NULL CHECK(length(trim(name)) > 0),
			category TEXT NOT NULL CHECK(length(trim(category)) > 0),
			description TEXT NOT NULL DEFAULT '',
			source_session_id INTEGER NOT NULL,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			signal_type TEXT NOT NULL DEFAULT 'unsigned',
			signed INTEGER NOT NULL DEFAULT 0,
			value_map TEXT NOT NULL DEFAULT '{}',
			scale REAL NOT NULL DEFAULT 1,
			offset REAL NOT NULL DEFAULT 0,
			unit TEXT NOT NULL DEFAULT '',
			minimum REAL,
			maximum REAL,
			confidence REAL NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'provisional' CHECK(status IN ('provisional','confirmed')),
			UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
		)`,
		`INSERT INTO manual_field_discoveries_new (
			id,network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,
			description,source_session_id,created_at,updated_at
		) SELECT id,network_id,can_id,is_extended,start_bit,bit_length,byte_order,name,category,
			description,source_session_id,created_at,updated_at FROM manual_field_discoveries`,
		`DROP TABLE manual_field_discoveries`,
		`ALTER TABLE manual_field_discoveries_new RENAME TO manual_field_discoveries`,
		`CREATE INDEX idx_manual_field_discoveries_category ON manual_field_discoveries(category, name)`,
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
