package main

import (
  "database/sql"
  "fmt"
  "time"
)

func migrateToV21(db *sql.DB) error {
  tx, err := db.Begin()
  if err != nil { return fmt.Errorf("cannot begin dual activity mode migration: %w", err) }
  rollback := func(cause error) error { _ = tx.Rollback(); return cause }
  steps := []string{
    "ALTER TABLE activity_sessions ADD COLUMN analysis_mode TEXT NOT NULL DEFAULT 'control' CHECK(analysis_mode IN ('control','grid'))",
    `CREATE TABLE app_preferences (preference_key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)`,
    `CREATE TABLE activity_grid_message_stats (session_id INTEGER NOT NULL REFERENCES activity_sessions(id) ON DELETE CASCADE, can_id INTEGER NOT NULL, is_extended INTEGER NOT NULL DEFAULT 0, frame_count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, interval_count INTEGER NOT NULL DEFAULT 0, mean_interval_ms REAL NOT NULL DEFAULT 0, m2 REAL NOT NULL DEFAULT 0, last_frame_id INTEGER NOT NULL, PRIMARY KEY(session_id,can_id,is_extended))`,
    `CREATE TABLE activity_grid_filters (session_id INTEGER NOT NULL REFERENCES activity_sessions(id) ON DELETE CASCADE, can_id INTEGER NOT NULL, is_extended INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL, through_frame_id INTEGER NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(session_id,can_id,is_extended))`,
    `CREATE TABLE activity_grid_session_state (session_id INTEGER PRIMARY KEY REFERENCES activity_sessions(id) ON DELETE CASCADE, clear_through_frame_id INTEGER NOT NULL DEFAULT 0, last_processed_frame_id INTEGER NOT NULL DEFAULT 0)`,
    `CREATE INDEX idx_activity_grid_stats_session_last ON activity_grid_message_stats(session_id,last_frame_id)`,
    "INSERT INTO app_preferences(preference_key,value,updated_at) VALUES('default_activity_mode','control',?)",
  }
  for i, statement := range steps {
    if i == 6 { _, err = tx.Exec(statement, time.Now().UTC().Format(time.RFC3339Nano)) } else { _, err = tx.Exec(statement) }
    if err != nil { return rollback(fmt.Errorf("dual activity mode migration step %d: %w", i+1, err)) }
  }
  if _, err = tx.Exec(`INSERT INTO schema_version(version,applied_at) VALUES(21,?)`, time.Now().UTC().Format(time.RFC3339Nano)); err != nil { return rollback(fmt.Errorf("cannot record schema version 21: %w", err)) }
  if err = tx.Commit(); err != nil { return fmt.Errorf("cannot commit dual activity mode migration: %w", err) }
  return nil
}
