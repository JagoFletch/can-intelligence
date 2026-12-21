package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

func applyMigrations(db *sql.DB) error {
	var version int

	err := db.QueryRow(
		`SELECT COALESCE(MAX(version), 0) FROM schema_version`,
	).Scan(&version)
	if err != nil {
		return fmt.Errorf("cannot read database schema version: %w", err)
	}

	if version < 2 {
		if err := migrateToV2(db); err != nil {
			return fmt.Errorf("migration to version 2 failed: %w", err)
		}
		version = 2
	}

	if version < 3 {
		if err := migrateToV3(db); err != nil {
			return fmt.Errorf("migration to version 3 failed: %w", err)
		}
		version = 3
	}

	if version < 4 {
		if err := migrateToV4(db); err != nil {
			return fmt.Errorf("migration to version 4 failed: %w", err)
		}
		version = 4
	}

	if version < 5 {
		if err := migrateToV5(db); err != nil {
			return fmt.Errorf("migration to version 5 failed: %w", err)
		}
		version = 5
	}

	if version < 6 {
		if err := migrateToV6(db); err != nil {
			return fmt.Errorf("migration to version 6 failed: %w", err)
		}
		version = 6
	}

	if version < 7 {
		if err := migrateToV7(db); err != nil {
			return fmt.Errorf("migration to version 7 failed: %w", err)
		}
		version = 7
	}

	if version < 8 {
		if err := migrateToV8(db); err != nil {
			return fmt.Errorf("migration to version 8 failed: %w", err)
		}
		version = 8
	}

	if version < 9 {
		if err := migrateToV9(db); err != nil {
			return fmt.Errorf("migration to version 9 failed: %w", err)
		}
		version = 9
	}

	if version < 10 {
		if err := migrateToV10(db); err != nil {
			return fmt.Errorf("migration to version 10 failed: %w", err)
		}
		version = 10
	}

	if version < 11 {
		if err := migrateToV11(db); err != nil {
			return fmt.Errorf("migration to version 11 failed: %w", err)
		}
		version = 11
	}

	if version < 12 {
		if err := migrateToV12(db); err != nil {
			return fmt.Errorf("migration to version 12 failed: %w", err)
		}
		version = 12
	}

	if version < 13 {
		if err := migrateToV13(db); err != nil {
			return fmt.Errorf("migration to version 13 failed: %w", err)
		}
		version = 13
	}

	if version < 14 {
		if err := migrateToV14(db); err != nil {
			return fmt.Errorf("migration to version 14 failed: %w", err)
		}
		version = 14
	}

	if version < 15 {
		if err := migrateToV15(db); err != nil {
			return fmt.Errorf("migration to version 15 failed: %w", err)
		}
		version = 15
	}

	if version < 16 {
		if err := migrateToV16(db); err != nil {
			return fmt.Errorf("migration to version 16 failed: %w", err)
		}
		version = 16
	}

	if version < 17 {
		if err := migrateToV17(db); err != nil {
			return fmt.Errorf("migration to version 17 failed: %w", err)
		}
		version = 17
	}

	if version < 18 {
		if err := migrateToV18(db); err != nil {
			return fmt.Errorf("migration to version 18 failed: %w", err)
		}
		version = 18
	}

	if version < 19 {
		if err := migrateToV19(db); err != nil {
			return fmt.Errorf("migration to version 19 failed: %w", err)
		}
		version = 19
	}

	if version < 20 { if err:=migrateToV20(db);err!=nil{return fmt.Errorf("migration to version 20 failed: %w",err)};version=20 }
	if version < 21 {
		if err := migrateToV21(db); err != nil { return fmt.Errorf("migration to version 21 failed: %w", err) }
		version = 21
	}
	if version < 22 {
		if err := migrateToV22(db); err != nil { return fmt.Errorf("migration to version 22 failed: %w", err) }
		version = 22
	}
	if version < 23 {
		if err := migrateToV23(db); err != nil {
			return fmt.Errorf("migration to version 23 failed: %w", err)
		}
		version = 23
	}
	if version < 24 {
		if err := migrateToV24(db); err != nil {
			return fmt.Errorf("migration to version 24 failed: %w", err)
		}
		version = 24
	}
	if version < 25 {
		if err := migrateToV25(db); err != nil {
			return fmt.Errorf("migration to version 25 failed: %w", err)
		}
		version = 25
	}
	if version < 26 {
		if err := migrateToV26(db); err != nil {
			return fmt.Errorf("migration to version 26 failed: %w", err)
		}
		version = 26
	}
	if version > 26 { return fmt.Errorf("database schema version %d is newer than this application supports",version) }

	return nil
}
func migrateToV2(db *sql.DB) error {
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("cannot obtain migration connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		return fmt.Errorf("cannot temporarily disable foreign keys: %w", err)
	}

	foreignKeysRestored := false
	defer func() {
		if !foreignKeysRestored {
			_, _ = conn.ExecContext(ctx, `PRAGMA foreign_keys = ON`)
		}
	}()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cannot begin migration transaction: %w", err)
	}

	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	steps := []string{
		`ALTER TABLE networks ADD COLUMN network_type TEXT NOT NULL DEFAULT 'unknown'`,
		`ALTER TABLE networks ADD COLUMN network_key TEXT`,

		`CREATE UNIQUE INDEX idx_networks_network_key
		 ON networks(network_key)`,

		`ALTER TABLE captures ADD COLUMN network_id INTEGER
		 REFERENCES networks(id)`,

		`INSERT INTO networks
			(name, interface, bitrate, description, created_at,
			 network_type, network_key)
		 SELECT
			'Virtual CAN software test',
			'vcan0',
			NULL,
			'Isolated virtual CAN network used for software testing',
			strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
			'virtual',
			'virtual:vcan0'
		 WHERE NOT EXISTS (
			SELECT 1 FROM networks WHERE network_key = 'virtual:vcan0'
		 )`,

		`UPDATE captures
		 SET network_id = (
			SELECT id FROM networks WHERE network_key = 'virtual:vcan0'
		 )
		 WHERE interface = 'vcan0'
		   AND mode = 'virtual'`,

		`CREATE TABLE can_messages_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER,
			can_id INTEGER NOT NULL,
			is_extended INTEGER NOT NULL DEFAULT 0,
			first_seen TEXT,
			last_seen TEXT,
			total_frames INTEGER NOT NULL DEFAULT 0,
			average_frequency REAL,
			description TEXT,
			confidence REAL NOT NULL DEFAULT 0,
			UNIQUE(network_id, can_id, is_extended),
			FOREIGN KEY(network_id) REFERENCES networks(id)
		)`,

		`INSERT INTO can_messages_new (
			id, network_id, can_id, is_extended,
			first_seen, last_seen, total_frames,
			average_frequency, description, confidence
		)
		SELECT
			id, network_id, can_id, 0,
			first_seen, last_seen, total_frames,
			average_frequency, description, confidence
		FROM can_messages`,

		`CREATE TABLE signals_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id INTEGER NOT NULL,
			name TEXT,
			start_bit INTEGER NOT NULL,
			bit_length INTEGER NOT NULL,
			byte_order TEXT,
			signed INTEGER NOT NULL DEFAULT 0,
			scale REAL NOT NULL DEFAULT 1,
			offset REAL NOT NULL DEFAULT 0,
			unit TEXT,
			minimum REAL,
			maximum REAL,
			confidence REAL NOT NULL DEFAULT 0,
			FOREIGN KEY(message_id) REFERENCES can_messages_new(id)
		)`,

		`INSERT INTO signals_new (
			id, message_id, name, start_bit, bit_length,
			byte_order, signed, scale, offset, unit,
			minimum, maximum, confidence
		)
		SELECT
			id, message_id, name, start_bit, bit_length,
			byte_order, signed, scale, offset, unit,
			minimum, maximum, confidence
		FROM signals`,

		`CREATE TABLE observations_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id INTEGER,
			signal_id INTEGER,
			observed_at TEXT NOT NULL,
			observation_type TEXT NOT NULL,
			value TEXT,
			context TEXT,
			FOREIGN KEY(message_id) REFERENCES can_messages_new(id),
			FOREIGN KEY(signal_id) REFERENCES signals_new(id)
		)`,

		`INSERT INTO observations_new (
			id, message_id, signal_id, observed_at,
			observation_type, value, context
		)
		SELECT
			id, message_id, signal_id, observed_at,
			observation_type, value, context
		FROM observations`,

		`DROP TABLE observations`,
		`DROP TABLE signals`,
		`DROP TABLE can_messages`,

		`ALTER TABLE can_messages_new RENAME TO can_messages`,
		`ALTER TABLE signals_new RENAME TO signals`,
		`ALTER TABLE observations_new RENAME TO observations`,

		`INSERT INTO schema_version(version, applied_at)
		 VALUES (2, ?)`,
	}

	for i, statement := range steps {
		if i == len(steps)-1 {
			_, err = tx.ExecContext(
				ctx,
				statement,
				time.Now().UTC().Format(time.RFC3339Nano),
			)
		} else {
			_, err = tx.ExecContext(ctx, statement)
		}

		if err != nil {
			return rollback(fmt.Errorf("migration step %d: %w", i+1, err))
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit migration: %w", err)
	}

	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
		return fmt.Errorf("cannot re-enable foreign keys: %w", err)
	}
	foreignKeysRestored = true

	rows, err := conn.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("cannot check migrated foreign keys: %w", err)
	}
	defer rows.Close()

	if rows.Next() {
		var table string
		var rowID sql.NullInt64
		var parent string
		var foreignKeyID int

		if err := rows.Scan(&table, &rowID, &parent, &foreignKeyID); err != nil {
			return fmt.Errorf("cannot read foreign-key check result: %w", err)
		}

		return fmt.Errorf(
			"foreign-key violation in %s (row %v, parent %s)",
			table, rowID, parent,
		)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("foreign-key check failed: %w", err)
	}

	return nil
}
