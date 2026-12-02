package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// migrateToV7 removes the hard-coded protocol CHECK constraint so guided
// training scenarios can be added without another table rebuild.
func migrateToV7(db *sql.DB) error {
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("cannot obtain migration connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); err != nil {
		return fmt.Errorf("cannot disable foreign keys for training migration: %w", err)
	}
	restored := false
	defer func() {
		if !restored {
			_, _ = conn.ExecContext(ctx, "PRAGMA foreign_keys = ON")
		}
	}()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cannot begin migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`CREATE TABLE training_sessions_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			protocol TEXT NOT NULL,
			status TEXT NOT NULL CHECK (status IN ('running','completed','aborted','failed','interrupted')),
			started_at TEXT NOT NULL,
			ended_at TEXT,
			capture_id INTEGER NOT NULL UNIQUE REFERENCES captures(id),
			network_id INTEGER NOT NULL REFERENCES networks(id),
			interface TEXT NOT NULL,
			bitrate INTEGER,
			error TEXT
		)`,
		`INSERT INTO training_sessions_new
			(id,protocol,status,started_at,ended_at,capture_id,network_id,interface,bitrate,error)
			SELECT id,protocol,status,started_at,ended_at,capture_id,network_id,interface,bitrate,error
			FROM training_sessions`,
		`DROP TABLE training_sessions`,
		`ALTER TABLE training_sessions_new RENAME TO training_sessions`,
		`CREATE INDEX idx_training_sessions_status ON training_sessions(status,id)`,
		`INSERT INTO schema_version(version,applied_at) VALUES (7,?)`,
	}
	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.ExecContext(ctx, statement, time.Now().UTC().Format(time.RFC3339Nano))
		} else {
			_, err = tx.ExecContext(ctx, statement)
		}
		if err != nil {
			return rollback(fmt.Errorf("migration step %d failed: %w", i+1, err))
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit migration: %w", err)
	}

	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		return fmt.Errorf("cannot restore foreign keys: %w", err)
	}
	restored = true

	rows, err := conn.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("cannot check migrated foreign keys: %w", err)
	}
	defer rows.Close()
	if rows.Next() {
		var table, parent string
		var rowID sql.NullInt64
		var key int
		if err := rows.Scan(&table, &rowID, &parent, &key); err != nil {
			return err
		}
		return fmt.Errorf("foreign-key violation in %s (row %v, parent %s)", table, rowID, parent)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("foreign-key check failed: %w", err)
	}
	return nil
}
