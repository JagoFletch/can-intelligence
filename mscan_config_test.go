package main

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func newMSCANConfigTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil { t.Fatal(err) }
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE app_preferences (
		preference_key TEXT PRIMARY KEY,
		value TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`); err != nil { t.Fatal(err) }
	t.Cleanup(func(){ _ = db.Close() })
	return db
}

func TestMSCANCandidateMustBeExplicitlyConfirmed(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	sources := physicalCaptureSources()
	configured, err := confirmedMSCANSource(db, sources)
	if err != nil { t.Fatal(err) }
	if configured[1].bitrate != 0 {
		t.Fatalf("MS-CAN bitrate without confirmation = %d, want disabled", configured[1].bitrate)
	}

	if err := saveMSCANCandidate(db, 500000); err != nil { t.Fatal(err) }
	configured, err = confirmedMSCANSource(db, sources)
	if err != nil { t.Fatal(err) }
	if configured[1].bitrate != 0 {
		t.Fatalf("passive candidate alone enabled MS-CAN at %d bit/s", configured[1].bitrate)
	}

	if err := saveMSCANPreference(db, msCANConfirmedBitratePreference, "500000"); err != nil { t.Fatal(err) }
	configured, err = confirmedMSCANSource(db, sources)
	if err != nil { t.Fatal(err) }
	if configured[1].bitrate != 500000 {
		t.Fatalf("confirmed MS-CAN bitrate = %d, want 500000", configured[1].bitrate)
	}
	if configured[0].bitrate != automaticHSCanBitrate {
		t.Fatalf("HS-CAN bitrate changed to %d", configured[0].bitrate)
	}
}

func TestNewDiscoveryInvalidatesPreviousCandidate(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	if err := saveMSCANCandidate(db, 125000); err != nil { t.Fatal(err) }
	if err := clearMSCANCandidate(db); err != nil { t.Fatal(err) }
	value, err := readMSCANPreference(db, msCANCandidateBitratePreference)
	if err != nil { t.Fatal(err) }
	if value != "" { t.Fatalf("stale candidate remains available: %s", value) }
	confirmed, err := readConfirmedMSCANBitrate(db)
	if err != nil { t.Fatal(err) }
	if confirmed != 0 { t.Fatalf("clearing a candidate changed confirmed bitrate to %d", confirmed) }
}

func TestReadConfirmedMSCANBitrateRejectsInvalidStoredValue(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	for _, value := range []string{"0", "250000", "125000x", "-1"} {
		if err := saveMSCANPreference(db, msCANConfirmedBitratePreference, value); err != nil { t.Fatal(err) }
		if bitrate, err := readConfirmedMSCANBitrate(db); err == nil || bitrate != 0 {
			t.Fatalf("invalid stored bitrate %q accepted as %d (err=%v)", value, bitrate, err)
		}
	}
}

func TestSaveMSCANCandidateRejectsUnapprovedBitrate(t *testing.T) {
	db := newMSCANConfigTestDB(t)
	for _, value := range []int{0, 250000, 1000000} {
		if err := saveMSCANCandidate(db, value); err == nil {
			t.Fatalf("unapproved candidate %d was saved", value)
		}
	}
}


// TestMigrationV25SeedsTheMeasuredMSCANBitrateWithoutOverridingAnExplicitSetting.
func TestMigrationV25SeedsTheMeasuredMSCANBitrateWithoutOverridingAnExplicitSetting(t *testing.T) {
	t.Run("seeds measured bitrate when unset", func(t *testing.T) {
		db := newMSCANConfigTestDB(t)
		if _, err := db.Exec(`CREATE TABLE schema_version (
			version INTEGER PRIMARY KEY,
			applied_at TEXT NOT NULL
		)`); err != nil {
			t.Fatal(err)
		}
		if err := saveMSCANCandidate(db, 500000); err != nil {
			t.Fatal(err)
		}
		if err := migrateToV25(db); err != nil {
			t.Fatalf("migration failed: %v", err)
		}
		bitrate, err := readConfirmedMSCANBitrate(db)
		if err != nil {
			t.Fatal(err)
		}
		if bitrate != 500000 {
			t.Fatalf("confirmed MS-CAN bitrate = %d, want 500000", bitrate)
		}
		candidate, err := readMSCANPreference(db, msCANCandidateBitratePreference)
		if err != nil {
			t.Fatal(err)
		}
		if candidate != "" {
			t.Fatalf("pending candidate was not cleared: %s", candidate)
		}
		var version int
		if err := db.QueryRow(`SELECT MAX(version) FROM schema_version`).Scan(&version); err != nil {
			t.Fatal(err)
		}
		if version != 25 {
			t.Fatalf("schema version = %d, want 25", version)
		}
	})

	t.Run("preserves an existing explicit setting", func(t *testing.T) {
		db := newMSCANConfigTestDB(t)
		if _, err := db.Exec(`CREATE TABLE schema_version (
			version INTEGER PRIMARY KEY,
			applied_at TEXT NOT NULL
		)`); err != nil {
			t.Fatal(err)
		}
		if err := saveMSCANPreference(db, msCANConfirmedBitratePreference, "125000"); err != nil {
			t.Fatal(err)
		}
		if err := migrateToV25(db); err != nil {
			t.Fatalf("migration failed: %v", err)
		}
		bitrate, err := readConfirmedMSCANBitrate(db)
		if err != nil {
			t.Fatal(err)
		}
		if bitrate != 125000 {
			t.Fatalf("existing confirmed bitrate was overwritten: %d", bitrate)
		}
	})
}
