package main

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func newDatabaseHandlerTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil { t.Fatal(err) }
	db.SetMaxOpenConns(1)
	schema := `
	PRAGMA foreign_keys = ON;
	CREATE TABLE networks (id INTEGER PRIMARY KEY, name TEXT NOT NULL, interface TEXT, bitrate INTEGER, description TEXT, created_at TEXT NOT NULL);
	CREATE TABLE captures (id INTEGER PRIMARY KEY, started_at TEXT NOT NULL, ended_at TEXT, interface TEXT NOT NULL, bitrate INTEGER, mode TEXT NOT NULL, description TEXT, frame_count INTEGER NOT NULL DEFAULT 0, network_id INTEGER);
	CREATE TABLE can_frames (id INTEGER PRIMARY KEY, capture_id INTEGER, timestamp TEXT NOT NULL, interface TEXT NOT NULL, can_id INTEGER NOT NULL, is_extended INTEGER NOT NULL DEFAULT 0, is_remote INTEGER NOT NULL DEFAULT 0, is_error INTEGER NOT NULL DEFAULT 0, dlc INTEGER NOT NULL, data BLOB NOT NULL);
	CREATE TABLE can_messages (id INTEGER PRIMARY KEY, network_id INTEGER, can_id INTEGER NOT NULL, is_extended INTEGER NOT NULL DEFAULT 0, first_seen TEXT, last_seen TEXT, total_frames INTEGER NOT NULL DEFAULT 0, average_frequency REAL, description TEXT, confidence REAL NOT NULL DEFAULT 0);
	CREATE TABLE message_dlc_stats (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL, dlc INTEGER NOT NULL, frame_count INTEGER NOT NULL DEFAULT 0);
	CREATE TABLE signals (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL);
	CREATE TABLE observations (id INTEGER PRIMARY KEY, message_id INTEGER, signal_id INTEGER);
	INSERT INTO networks (id,name,interface,bitrate,created_at) VALUES (1,'Virtual CAN software test','vcan0',NULL,'2026-11-28');
	INSERT INTO captures (id,started_at,ended_at,interface,bitrate,mode,frame_count,network_id) VALUES (1,'2026-11-28T13:00:00Z','2026-11-28T13:01:00Z','vcan0',NULL,'virtual',1,1);
	INSERT INTO can_frames (id,capture_id,timestamp,interface,can_id,is_extended,is_remote,is_error,dlc,data) VALUES (1,1,'2026-11-28T13:00:01Z','vcan0',291,0,0,0,4,X'AABBCCDD');
	INSERT INTO can_messages (id,network_id,can_id,is_extended,first_seen,last_seen,total_frames,description,confidence) VALUES (1,1,291,0,'2026-11-28T13:00:01Z','2026-11-28T13:00:01Z',1,'',0);
	INSERT INTO message_dlc_stats (id,message_id,dlc,frame_count) VALUES (1,1,4,1);
	INSERT INTO signals (id,message_id) VALUES (1,1);
	INSERT INTO observations (id,message_id,signal_id) VALUES (1,1,1);
	`
	if _, err := db.Exec(schema); err != nil { _ = db.Close(); t.Fatalf("cannot create database handler test schema: %v",err) }
	t.Cleanup(func(){ _ = db.Close() })
	return db
}
