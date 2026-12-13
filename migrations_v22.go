package main

import (
  "database/sql"
  "fmt"
  "time"
)

func migrateToV22(db *sql.DB) error {
  tx, err := db.Begin()
  if err != nil { return fmt.Errorf("cannot begin field activity migration: %w", err) }
  rollback := func(cause error) error { _ = tx.Rollback(); return cause }
  statements := []string{
    `CREATE TABLE activity_grid_field_filters (
      session_id INTEGER NOT NULL REFERENCES activity_sessions(id) ON DELETE CASCADE,
      can_id INTEGER NOT NULL,
      is_extended INTEGER NOT NULL DEFAULT 0,
      start_bit INTEGER NOT NULL,
      bit_length INTEGER NOT NULL CHECK(bit_length IN (1,8)),
      status TEXT NOT NULL DEFAULT 'hidden' CHECK(status IN ('hidden','reactivated','unhidden')),
      last_value INTEGER NOT NULL,
      last_checked_frame_id INTEGER NOT NULL,
      reactivated_at_frame_id INTEGER,
      reactivated_value INTEGER,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      PRIMARY KEY(session_id,can_id,is_extended,start_bit,bit_length)
    )`,
    `CREATE INDEX idx_activity_grid_field_filters_status
      ON activity_grid_field_filters(session_id,status,can_id,is_extended)`,
    `INSERT INTO schema_version(version,applied_at) VALUES(22,?)`,
  }
  for i, statement := range statements {
    if i == len(statements)-1 { _, err = tx.Exec(statement, time.Now().UTC().Format(time.RFC3339Nano)) } else { _, err = tx.Exec(statement) }
    if err != nil { return rollback(fmt.Errorf("field activity migration step %d: %w", i+1, err)) }
  }
  if err = tx.Commit(); err != nil { return fmt.Errorf("cannot commit field activity migration: %w", err) }
  return nil
}
