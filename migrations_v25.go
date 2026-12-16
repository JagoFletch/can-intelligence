package main

import (
	"database/sql"
	"fmt"
	"time"
)

// migrateToV25 records the MS-CAN bitrate established by passive testing on
// the project's Transit: 500 kbit/s produced 4,525 valid frames, while
// 125 kbit/s produced none. Preserve any bitrate already explicitly saved.
// The candidate is no longer pending once this measured setting is seeded.
func migrateToV25(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin MS-CAN confirmation migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := tx.Exec(
		`INSERT OR IGNORE INTO app_preferences(preference_key, value, updated_at)
		 VALUES('ms_can_confirmed_bitrate', '500000', ?)`,
		now,
	); err != nil {
		return rollback(fmt.Errorf("cannot seed confirmed MS-CAN bitrate: %w", err))
	}
	if _, err := tx.Exec(
		`DELETE FROM app_preferences
		 WHERE preference_key IN ('ms_can_candidate_bitrate', 'ms_can_candidate_at')`,
	); err != nil {
		return rollback(fmt.Errorf("cannot clear pending MS-CAN candidate: %w", err))
	}
	if _, err := tx.Exec(
		`INSERT INTO schema_version(version, applied_at) VALUES(25, ?)`,
		now,
	); err != nil {
		return rollback(fmt.Errorf("cannot record schema version 25: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit MS-CAN confirmation migration: %w", err)
	}
	return nil
}
