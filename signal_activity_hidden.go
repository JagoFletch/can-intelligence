package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type hiddenSignalIdentity struct {
	NetworkID int64  `json:"network_id"`
	CANID     int64  `json:"can_id"`
	Extended  bool   `json:"extended"`
	StartBit  int    `json:"start_bit"`
	BitLength int    `json:"bit_length"`
	ByteOrder string `json:"byte_order"`
	HiddenAt  string `json:"hidden_at"`
}

func migrateToV13(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("cannot begin signal activity exclusion migration: %w", err)
	}
	rollback := func(cause error) error {
		_ = tx.Rollback()
		return cause
	}
	_, err = tx.Exec(`
		CREATE TABLE signal_activity_hidden (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			network_id INTEGER NOT NULL,
			can_id INTEGER NOT NULL,
			is_extended INTEGER NOT NULL DEFAULT 0 CHECK(is_extended IN (0,1)),
			start_bit INTEGER NOT NULL,
			bit_length INTEGER NOT NULL,
			byte_order TEXT NOT NULL,
			hidden_at TEXT NOT NULL,
			UNIQUE(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
		)`)
	if err != nil {
		return rollback(fmt.Errorf("cannot create hidden signal table: %w", err))
	}
	_, err = tx.Exec(`CREATE INDEX idx_signal_activity_hidden_can_id
		ON signal_activity_hidden(can_id, is_extended)`)
	if err != nil {
		return rollback(fmt.Errorf("cannot index hidden signals: %w", err))
	}
	_, err = tx.Exec(`INSERT INTO schema_version(version, applied_at) VALUES (13, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return rollback(fmt.Errorf("cannot record schema version 13: %w", err))
	}
	return tx.Commit()
}

func (a *App) handleSignalActivityHidden(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := a.db.Query(`SELECT network_id, can_id, is_extended, start_bit,
			bit_length, byte_order, hidden_at
			FROM signal_activity_hidden
			ORDER BY hidden_at DESC, id DESC`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read hidden signal exclusions: " + err.Error()})
			return
		}
		defer rows.Close()
		hidden := make([]hiddenSignalIdentity, 0)
		for rows.Next() {
			var item hiddenSignalIdentity
			var extended int
			if err := rows.Scan(&item.NetworkID, &item.CANID, &extended, &item.StartBit,
				&item.BitLength, &item.ByteOrder, &item.HiddenAt); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read hidden signal exclusion: " + err.Error()})
				return
			}
			item.Extended = extended != 0
			hidden = append(hidden, item)
		}
		if err := rows.Err(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot finish reading hidden signal exclusions: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"hidden": hidden, "count": len(hidden)})
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		var request struct {
			CandidateID int64 `json:"candidate_id"`
			Hidden      *bool `json:"hidden"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.CandidateID <= 0 || request.Hidden == nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A valid candidate_id and hidden value are required"})
			return
		}
		var runID int64
		if err := a.db.QueryRow(`SELECT id FROM signal_analysis_runs
			WHERE status='completed' ORDER BY id DESC LIMIT 1`).Scan(&runID); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "No completed signal analysis is available"})
			return
		}
		var item hiddenSignalIdentity
		var extended int
		err := a.db.QueryRow(`SELECT COALESCE(m.network_id,0), m.can_id, m.is_extended,
			sc.start_bit, sc.bit_length, sc.byte_order
			FROM signal_candidates sc
			JOIN can_messages m ON m.id=sc.message_id
			WHERE sc.id=? AND sc.run_id=?`, request.CandidateID, runID).Scan(
			&item.NetworkID, &item.CANID, &extended, &item.StartBit, &item.BitLength, &item.ByteOrder)
		if err != nil {
			if err == sql.ErrNoRows {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "Signal candidate is no longer in the current analysis"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot identify signal candidate: " + err.Error()})
			return
		}
		item.Extended = extended != 0
		if *request.Hidden {
			_, err = a.db.Exec(`INSERT INTO signal_activity_hidden
				(network_id, can_id, is_extended, start_bit, bit_length, byte_order, hidden_at)
				VALUES (?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(network_id, can_id, is_extended, start_bit, bit_length, byte_order)
				DO NOTHING`,
				item.NetworkID, item.CANID, extended, item.StartBit, item.BitLength,
				item.ByteOrder, time.Now().UTC().Format(time.RFC3339Nano))
		} else {
			_, err = a.db.Exec(`DELETE FROM signal_activity_hidden
				WHERE network_id=? AND can_id=? AND is_extended=? AND start_bit=?
				AND bit_length=? AND byte_order=?`,
				item.NetworkID, item.CANID, extended, item.StartBit, item.BitLength, item.ByteOrder)
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot update signal activity exclusion: " + err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "hidden": *request.Hidden})
	default:
		w.Header().Set("Allow", "GET, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET or POST required"})
	}
}
