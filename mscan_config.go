package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	msCANConfirmedBitratePreference = "ms_can_confirmed_bitrate"
	msCANCandidateBitratePreference = "ms_can_candidate_bitrate"
	msCANCandidateAtPreference      = "ms_can_candidate_at"
)

func readMSCANPreference(db *sql.DB, key string) (string, error) {
	var value string
	err := db.QueryRow("SELECT value FROM app_preferences WHERE preference_key=?", key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("cannot read %s: %w", key, err)
	}
	return strings.TrimSpace(value), nil
}

func readConfirmedMSCANBitrate(db *sql.DB) (int, error) {
	value, err := readMSCANPreference(db, msCANConfirmedBitratePreference)
	if err != nil || value == "" {
		return 0, err
	}
	bitrate, err := strconv.Atoi(value)
	if err != nil || (bitrate != 125000 && bitrate != 500000) {
		return 0, fmt.Errorf("stored MS-CAN bitrate %q is invalid; MS-CAN remains disabled", value)
	}
	return bitrate, nil
}

func saveMSCANPreference(db *sql.DB, key, value string) error {
	_, err := db.Exec(`INSERT INTO app_preferences(preference_key,value,updated_at)
		VALUES(?,?,?) ON CONFLICT(preference_key) DO UPDATE
		SET value=excluded.value,updated_at=excluded.updated_at`,
		key, value, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("cannot save %s: %w", key, err)
	}
	return nil
}

func clearMSCANCandidate(db *sql.DB) error {
	if _, err := db.Exec("DELETE FROM app_preferences WHERE preference_key IN (?,?)",
		msCANCandidateBitratePreference, msCANCandidateAtPreference); err != nil {
		return fmt.Errorf("cannot invalidate previous MS-CAN candidate: %w", err)
	}
	return nil
}

func saveMSCANCandidate(db *sql.DB, bitrate int) error {
	if bitrate != 125000 && bitrate != 500000 {
		return fmt.Errorf("unapproved MS-CAN candidate bitrate %d", bitrate)
	}
	if err := saveMSCANPreference(db, msCANCandidateBitratePreference, strconv.Itoa(bitrate)); err != nil {
		return err
	}
	return saveMSCANPreference(db, msCANCandidateAtPreference, time.Now().UTC().Format(time.RFC3339Nano))
}

func confirmedMSCANSource(db *sql.DB, sources []captureSource) ([]captureSource, error) {
	bitrate, err := readConfirmedMSCANBitrate(db)
	if err != nil {
		return sources, err
	}
	for i := range sources {
		if sources[i].interfaceName == "can1" {
			sources[i].bitrate = bitrate
		}
	}
	return sources, nil
}

// handleMSCANConfiguration exposes the stored passive candidate and confirmed
// setting. POST confirms only the exact candidate produced by discovery.
func (a *App) handleMSCANConfiguration(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		confirmed, err := readConfirmedMSCANBitrate(a.db)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		candidateText, err := readMSCANPreference(a.db, msCANCandidateBitratePreference)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		candidate, _ := strconv.Atoi(candidateText)
		candidateAt, err := readMSCANPreference(a.db, msCANCandidateAtPreference)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"confirmed_bitrate": confirmed,
			"candidate_bitrate": candidate,
			"candidate_at": candidateAt,
			"ms_can_enabled": confirmed > 0,
		})
	case http.MethodPost:
		var request struct { Bitrate int `json:"bitrate"` }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A valid candidate bitrate is required"})
			return
		}
		if request.Bitrate != 125000 && request.Bitrate != 500000 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "MS-CAN bitrate must be 125000 or 500000"})
			return
		}

		canControlMutex.Lock()
		defer canControlMutex.Unlock()
		mode, err := readMileageMode()
		if err != nil || mode != "VAN" {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN can only be enabled in verified VAN mode"})
			return
		}
		for _, name := range []string{"can0", "can1"} {
			if err := verifyCANAdapterIdentity(name); err != nil {
				writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("%s adapter identity check failed: %v", name, err)})
				return
			}
		}
		if !canInterfacePresentFor("can1") {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "The verified MS-CAN adapter has no can1 interface"})
			return
		}
		if a.capture != nil && a.capture.getStatusForInterface("can1").Running {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN receiver is already running; configuration cannot be changed while capturing"})
			return
		}
		up, stateErr := canInterfaceStateFor("can1")
		if stateErr != nil || up {
			message := "can1 must be verified DOWN before confirming its bitrate"
			if stateErr != nil { message = stateErr.Error() }
			writeJSON(w, http.StatusConflict, map[string]string{"error": message})
			return
		}
		candidateText, err := readMSCANPreference(a.db, msCANCandidateBitratePreference)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if candidateText != strconv.Itoa(request.Bitrate) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "The requested bitrate does not match the latest successful passive discovery candidate. Run discovery again."})
			return
		}
		if err := saveMSCANPreference(a.db, msCANConfirmedBitratePreference, candidateText); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "confirmed_bitrate": request.Bitrate,
			"message": "MS-CAN bitrate confirmed. The automatic receiver will configure can1 in listen-only mode.",
		})
	default:
		w.Header().Set("Allow", "GET, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET or POST required"})
	}
}
