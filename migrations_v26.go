package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV26 corrects the MS-CAN bitrate seeded by migration 25.
// A simultaneous passive test of both labelled vehicle networks established
// can0/HS-CAN at 500 kbit/s and can1/MS-CAN at 125 kbit/s. Migration 25 had
// assigned the observed 500 kbit/s rate to MS-CAN in error.
func migrateToV26(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin CAN bitrate correction migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := tx.Exec(
		`UPDATE app_preferences
		 SET value = '125000', updated_at = ?
		 WHERE preference_key = 'ms_can_confirmed_bitrate'
		   AND value = '500000'`,
		now,
	); err != nil {
		return rollback(fmt.Errorf("cannot correct confirmed MS-CAN bitrate: %w", err))
	}
	if _, err := tx.Exec(
		`INSERT INTO schema_version(version, applied_at) VALUES(26, ?)`,
		now,
	); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 26: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit CAN bitrate correction migration: %w", err)
	}
	return nil
}
