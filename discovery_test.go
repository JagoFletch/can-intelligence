package main

import (
	"database/sql"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func newDiscoveryTestDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}

	db.SetMaxOpenConns(1)

	schema := `
	PRAGMA foreign_keys = ON;

	CREATE TABLE networks (
		id INTEGER PRIMARY KEY,
		name TEXT NOT NULL
	);

	INSERT INTO networks (id, name)
	VALUES (1, 'Network One'), (2, 'Network Two');

	CREATE TABLE can_messages (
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
		first_seen_ns INTEGER,
		last_seen_ns INTEGER,
		UNIQUE(network_id, can_id, is_extended),
		FOREIGN KEY(network_id) REFERENCES networks(id)
	);

	CREATE TABLE message_dlc_stats (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		message_id INTEGER NOT NULL,
		dlc INTEGER NOT NULL CHECK (dlc BETWEEN 0 AND 8),
		frame_count INTEGER NOT NULL DEFAULT 0,
		first_seen TEXT,
		last_seen TEXT,
		UNIQUE(message_id, dlc),
		FOREIGN KEY(message_id)
			REFERENCES can_messages(id) ON DELETE CASCADE
	);
	`

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		t.Fatalf("cannot create test schema: %v", err)
	}

	t.Cleanup(func() {
		db.Close()
	})

	return db
}

func discoveryTestFrame(canID uint32, extended bool, dlc int, timestamp time.Time) parsedCANFrame {
	return parsedCANFrame{
		canID:       canID,
		extended:    extended,
		dlc:         dlc,
		timestampNS: timestamp.UnixNano(),
	}
}

func recordDiscoveryTestFrame(t *testing.T, db *sql.DB, networkID int64, frame parsedCANFrame) {
	t.Helper()

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}

	if err := updateMessageDiscovery(tx, networkID, frame); err != nil {
		tx.Rollback()
		t.Fatalf("message discovery failed: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestMessageDiscoveryCountsAndSeparatesMessages(t *testing.T) {
	db := newDiscoveryTestDB(t)

	t1 := time.Date(2026, 11, 28, 10, 0, 0, 100000000, time.UTC)
	t2 := t1.Add(time.Second)
	t3 := t2.Add(time.Second)
	t4 := t3.Add(time.Second)

	// Deliberately record the later timestamp before the earlier one.
	recordDiscoveryTestFrame(t, db, 1, discoveryTestFrame(0x123, false, 8, t2))
	recordDiscoveryTestFrame(t, db, 1, discoveryTestFrame(0x123, false, 4, t1))

	// Same CAN ID, but extended format: this must be a separate message.
	recordDiscoveryTestFrame(t, db, 1, discoveryTestFrame(0x123, true, 8, t3))

	// Same standard CAN ID on another network: also separate.
	recordDiscoveryTestFrame(t, db, 2, discoveryTestFrame(0x123, false, 2, t4))

	var messageCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&messageCount); err != nil {
		t.Fatal(err)
	}
	if messageCount != 3 {
		t.Fatalf("expected 3 distinct messages, got %d", messageCount)
	}

	var totalFrames int
	var firstNS, lastNS int64
	var firstSeen, lastSeen string

	err := db.QueryRow(`
		SELECT total_frames, first_seen_ns, last_seen_ns, first_seen, last_seen
		FROM can_messages
		WHERE network_id = 1 AND can_id = 291 AND is_extended = 0
	`).Scan(&totalFrames, &firstNS, &lastNS, &firstSeen, &lastSeen)
	if err != nil {
		t.Fatal(err)
	}

	if totalFrames != 2 {
		t.Fatalf("expected 2 frames for standard message, got %d", totalFrames)
	}
	if firstNS != t1.UnixNano() || lastNS != t2.UnixNano() {
		t.Fatalf("incorrect timestamp range: first=%d last=%d", firstNS, lastNS)
	}
	if firstSeen != t1.Format(time.RFC3339Nano) || lastSeen != t2.Format(time.RFC3339Nano) {
		t.Fatalf("incorrect displayed timestamp range: first=%s last=%s", firstSeen, lastSeen)
	}

	rows, err := db.Query(`
		SELECT dlc, frame_count
		FROM message_dlc_stats
		WHERE message_id = (
			SELECT id FROM can_messages
			WHERE network_id = 1 AND can_id = 291 AND is_extended = 0
		)
		ORDER BY dlc
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	got := make(map[int]int)
	for rows.Next() {
		var dlc, count int
		if err := rows.Scan(&dlc, &count); err != nil {
			t.Fatal(err)
		}
		got[dlc] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	if got[4] != 1 || got[8] != 1 || len(got) != 2 {
		t.Fatalf("unexpected DLC counts: %v", got)
	}
}

func TestMessageDiscoveryFailureDoesNotRequireRawFrameRollback(t *testing.T) {
	db := newDiscoveryTestDB(t)
	if _, err := db.Exec(`CREATE TABLE can_frames (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}

	// Commit raw evidence independently before attempting the derived catalogue update.
	if _, err := db.Exec(`INSERT INTO can_frames (id, data) VALUES (1, X'1122')`); err != nil {
		t.Fatal(err)
	}

	catalogueTx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	frame := discoveryTestFrame(0x123, false, 2, time.Now().UTC())
	if err := updateMessageDiscovery(catalogueTx, 999, frame); err == nil {
		_ = catalogueTx.Rollback()
		t.Fatal("expected catalogue update to fail for an unknown network")
	}
	if err := catalogueTx.Rollback(); err != nil {
		t.Fatal(err)
	}

	var rawCount, messageCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM can_frames`).Scan(&rawCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&messageCount); err != nil {
		t.Fatal(err)
	}
	if rawCount != 1 || messageCount != 0 {
		t.Fatalf("raw evidence should survive catalogue failure: raw frames=%d messages=%d", rawCount, messageCount)
	}
}

func TestMessageDiscoveryDLCTracksTimestampRange(t *testing.T) {
	db := newDiscoveryTestDB(t)

	earlier := time.Date(2026, 11, 28, 10, 0, 0, 100000000, time.UTC)
	later := earlier.Add(5 * time.Second)

	// Record the later frame first to test out-of-order timestamps.
	recordDiscoveryTestFrame(t, db, 1,
		discoveryTestFrame(0x456, false, 8, later))
	recordDiscoveryTestFrame(t, db, 1,
		discoveryTestFrame(0x456, false, 8, earlier))

	var count int
	var firstSeen, lastSeen string

	err := db.QueryRow(`
		SELECT frame_count, first_seen, last_seen
		FROM message_dlc_stats
		WHERE message_id = (
			SELECT id FROM can_messages
			WHERE network_id = 1 AND can_id = 1110
			AND is_extended = 0
		)
		AND dlc = 8
	`).Scan(&count, &firstSeen, &lastSeen)
	if err != nil {
		t.Fatal(err)
	}

	if count != 2 {
		t.Fatalf("expected 2 DLC frames, got %d", count)
	}

	expectedFirst := earlier.Format("2006-01-02T15:04:05.000000000Z")
	expectedLast := later.Format("2006-01-02T15:04:05.000000000Z")

	if firstSeen != expectedFirst || lastSeen != expectedLast {
		t.Fatalf("incorrect DLC timestamp range: first=%s last=%s",
			firstSeen, lastSeen)
	}
}
