#!/usr/bin/env bash
set -Eeuo pipefail

# Export a consistent, read-only CAN Intelligence dataset for offline analysis.
# Usage: ./scripts/export-dataset.sh [output-directory]
#
# The export contains compressed, ID-ranged frame CSV files so each file stays
# comfortably below GitHub's individual file-size limit in normal use.

SOURCE_DB="${CAN_INTELLIGENCE_DB:-/var/lib/can-intelligence/can-intelligence.db}"
OUT_BASE="${1:-$HOME/can-intelligence-exports}"
FRAMES_PER_FILE=250000

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

for command in sqlite3 gzip sha256sum; do
  command -v "$command" >/dev/null 2>&1 || fail "Required command not found: $command"
done

[[ -r "$SOURCE_DB" ]] || fail "Database is not readable: $SOURCE_DB"
mkdir -p "$OUT_BASE"

# Export from a consistent SQLite online-backup snapshot. The live receiver
# can continue writing to the source database while this snapshot is made.
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
EXPORT_NAME="transit-can-export-$TIMESTAMP"
EXPORT_PATH="$OUT_BASE/$EXPORT_NAME"
[[ ! -e "$EXPORT_PATH" ]] || fail "Export destination already exists: $EXPORT_PATH"

STAGE="$(mktemp -d "$OUT_BASE/.can-export.XXXXXX")"
cleanup() {
  rm -rf "$STAGE"
}
trap cleanup EXIT

SNAPSHOT_DB="$STAGE/source-snapshot.db"
printf 'Taking a consistent SQLite snapshot (live CAN reception continues)...\n'
sqlite3 -readonly "$SOURCE_DB" ".backup '$SNAPSHOT_DB'" || fail "Could not create a consistent SQLite snapshot"
DB="$SNAPSHOT_DB"

export_csv() {
  local filename="$1"
  local query="$2"
  sqlite3 -readonly -header -csv "$DB" "$query" > "$STAGE/$filename"
}

printf 'Exporting capture and network metadata...\n'

export_csv "schema-versions.csv" "
SELECT version, applied_at
FROM schema_version
ORDER BY version;
"

export_csv "networks.csv" "
SELECT id, name, interface, bitrate, description, created_at,
       network_type, network_key
FROM networks
ORDER BY id;
"

export_csv "captures.csv" "
SELECT c.id, c.started_at, c.ended_at, c.interface, c.bitrate,
       c.mode, c.description, c.frame_count, c.network_id,
       COALESCE(n.name, '') AS network_name,
       COALESCE(n.network_type, '') AS network_type,
       COALESCE(n.network_key, '') AS network_key
FROM captures c
LEFT JOIN networks n ON n.id = c.network_id
ORDER BY c.id;
"

export_csv "activity-sessions.csv" "
SELECT id, network_id, interface, capture_id_started, started_at,
       ended_at, start_frame_id, activity_start_frame_id, end_frame_id, status, analysis_mode
FROM activity_sessions
ORDER BY id;
"

export_csv "activity-baseline-bits.csv" "
SELECT session_id, printf('0x%X', can_id) AS can_id, is_extended,
       start_bit, baseline_value, is_stable, sample_count
FROM activity_baseline_bits
ORDER BY session_id, can_id, is_extended, start_bit;
"

export_csv "activity-grid-message-stats.csv" "
SELECT session_id, can_id, is_extended, frame_count, first_seen, last_seen, interval_count, mean_interval_ms, m2, last_frame_id
FROM activity_grid_message_stats ORDER BY session_id,can_id,is_extended;
"

export_csv "activity-grid-filters.csv" "
SELECT session_id, can_id, is_extended, reason, through_frame_id, created_at
FROM activity_grid_filters ORDER BY session_id,can_id,is_extended;
"

export_csv "activity-grid-field-filters.csv" "
SELECT session_id,printf('0x%X',can_id) AS can_id,is_extended,start_bit,bit_length,status,last_value,last_checked_frame_id,reactivated_at_frame_id,reactivated_value,created_at,updated_at
FROM activity_grid_field_filters ORDER BY session_id,can_id,is_extended,start_bit,bit_length;
"

export_csv "activity-grid-session-state.csv" "
SELECT session_id,clear_through_frame_id,last_processed_frame_id FROM activity_grid_session_state ORDER BY session_id;
"

export_csv "app-preferences.csv" "
SELECT preference_key,value,updated_at FROM app_preferences ORDER BY preference_key;
"
export_csv "activity-background-noise.csv" "
SELECT id, network_id, printf('0x%X', can_id) AS can_id, is_extended,
       start_bit, bit_length, byte_order, marked_at, source_session_id
FROM activity_background_noise
ORDER BY id;
"

export_csv "manual-message-discoveries.csv" "
SELECT id, network_id, printf('0x%X', can_id) AS can_id, is_extended,
       name, category, description, source_session_id, created_at, updated_at
FROM manual_message_discoveries
ORDER BY id;
"

export_csv "manual-field-discoveries.csv" "
SELECT id, network_id, printf('0x%X', can_id) AS can_id, is_extended,
       start_bit, bit_length, byte_order, name, category, description,
       signal_type, signed, value_map, scale, offset, unit, minimum, maximum,
       confidence, status, source_session_id, created_at, updated_at
FROM manual_field_discoveries
ORDER BY id;
"

export_csv "training-sessions.csv" "
SELECT id, protocol, status, started_at, ended_at, capture_id,
       network_id, interface, bitrate, error
FROM training_sessions
ORDER BY id;
"

export_csv "training-phases.csv" "
SELECT id, training_session_id, sequence, phase_key, label, instruction,
       started_at, confirmed_at, ended_at, start_frame_id, end_frame_id
FROM training_phases
ORDER BY training_session_id, sequence;
"

export_csv "vehicle-baselines.csv" "
SELECT id, training_session_id, capture_id, network_id, interface, bitrate,
       started_at, completed_at, frame_count, distinct_can_ids
FROM vehicle_baselines
ORDER BY id;
"

export_csv "bitrate-sweeps.csv" "
SELECT id, status, started_at, completed_at, error
FROM bitrate_sweeps
ORDER BY id;
"

export_csv "bitrate-sweep-results.csv" "
SELECT id, sweep_id, bitrate, started_at, duration_ms, frames_received,
       interface_details, statistics, error
FROM bitrate_sweep_results
ORDER BY sweep_id, bitrate;
"

export_csv "signal-context-observations.csv" "
SELECT id, run_id, candidate_id, message_id, context_type, source_phase_id,
       training_session_id, phase_key, reference_state, sample_count,
       unique_values, minimum_value, maximum_value, change_rate,
       value_counts_json, created_at, transition_count, first_value,
       last_value, leading_run_fraction, trailing_run_fraction,
       transition_interval_count, mean_transition_interval_seconds,
       stddev_transition_interval_seconds, transition_interval_cv,
       minimum_transition_interval_seconds, maximum_transition_interval_seconds,
       timing_valid, transition_events_json, transition_events_truncated
FROM signal_context_observations
ORDER BY id;
"

export_csv "legacy-signal-activity-hidden.csv" "
SELECT id, network_id, printf('0x%X', can_id) AS can_id, is_extended,
       start_bit, bit_length, byte_order, hidden_at
FROM signal_activity_hidden
ORDER BY id;
"

export_csv "legacy-signal-activity-background-noise.csv" "
SELECT id, network_id, printf('0x%X', can_id) AS can_id, is_extended,
       start_bit, bit_length, byte_order, marked_at, source_run_id,
       source_start_frame_id, source_end_frame_id
FROM signal_activity_background_noise
ORDER BY id;
"

export_csv "messages.csv" "
SELECT m.id, m.network_id, COALESCE(n.name, '') AS network_name,
       COALESCE(n.network_type, '') AS network_type,
       printf('0x%X', m.can_id) AS can_id,
       m.is_extended, m.first_seen, m.last_seen, m.total_frames,
       m.average_frequency, m.description, m.confidence
FROM can_messages m
LEFT JOIN networks n ON n.id = m.network_id
ORDER BY m.network_id, m.can_id, m.is_extended;
"

export_csv "message-dlc-stats.csv" "
SELECT d.id, d.message_id, printf('0x%X', m.can_id) AS can_id,
       d.dlc, d.frame_count, d.first_seen, d.last_seen
FROM message_dlc_stats d
JOIN can_messages m ON m.id = d.message_id
ORDER BY d.message_id, d.dlc;
"

export_csv "signals.csv" "
SELECT id, message_id, name, start_bit, bit_length, byte_order,
       signed, scale, offset, unit, minimum, maximum, confidence
FROM signals
ORDER BY message_id, start_bit, bit_length;
"

export_csv "observations.csv" "
SELECT id, message_id, signal_id, observed_at, observation_type,
       value, context
FROM observations
ORDER BY id;
"

export_csv "interpretations.csv" "
SELECT id, entity_type, entity_id, interpretation, category,
       confidence, evidence, created_at, supersedes_id
FROM interpretations
ORDER BY id;
"

export_csv "signal-analysis-runs.csv" "
SELECT id, status, started_at, completed_at, max_frame_id,
       total_messages, processed_messages, error
FROM signal_analysis_runs
ORDER BY id;
"

export_csv "signal-analysis-message-state.csv" "
SELECT run_id, message_id, status, frame_count, error, updated_at
FROM signal_analysis_message_state
ORDER BY run_id, message_id;
"

export_csv "signal-candidates.csv" "
SELECT sc.id, sc.run_id, sc.message_id,
       printf('0x%X', m.can_id) AS can_id,
       m.is_extended, sc.start_bit, sc.bit_length, sc.byte_order,
       sc.sample_count, sc.unique_values, sc.minimum_value,
       sc.maximum_value, sc.change_rate, sc.confidence, sc.created_at
FROM signal_candidates sc
JOIN can_messages m ON m.id = sc.message_id
ORDER BY sc.run_id, m.can_id, sc.start_bit, sc.bit_length, sc.byte_order;
"

printf 'Exporting raw CAN frames in chunks...\n'

MAX_FRAME_ID="$(sqlite3 -readonly "$DB" "SELECT COALESCE(MAX(id), 0) FROM can_frames;")"
FRAME_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM can_frames;")"
CHUNK_COUNT=0

for ((start_id = 1; start_id <= MAX_FRAME_ID; start_id += FRAMES_PER_FILE)); do
  end_id=$((start_id + FRAMES_PER_FILE - 1))
  if (( end_id > MAX_FRAME_ID )); then
    end_id="$MAX_FRAME_ID"
  fi

  chunk_rows="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM can_frames WHERE id BETWEEN $start_id AND $end_id;")"
  if (( chunk_rows == 0 )); then
    continue
  fi

  filename="$(printf 'frames-%07d-%07d.csv.gz' "$start_id" "$end_id")"
  sqlite3 -readonly -header -csv "$DB" "
    SELECT f.id AS frame_id,
           f.capture_id,
           f.timestamp,
           f.interface,
           printf('0x%X', f.can_id) AS can_id,
           f.is_extended,
           f.is_remote,
           f.is_error,
           f.dlc,
           hex(f.data) AS data_hex
    FROM can_frames f
    WHERE f.id BETWEEN $start_id AND $end_id
    ORDER BY f.id;
  " | gzip -1 > "$STAGE/$filename"

  CHUNK_COUNT=$((CHUNK_COUNT + 1))
  printf '  %s: %s frames\n' "$filename" "$chunk_rows"
done

SCHEMA_VERSION="$(sqlite3 -readonly "$DB" "SELECT COALESCE(MAX(version), 0) FROM schema_version;")"
NETWORK_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM networks;")"
CAPTURE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM captures;")"
MESSAGE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM can_messages;")"
CANDIDATE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM signal_candidates;")"
ACTIVITY_SESSION_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM activity_sessions;")"
BACKGROUND_NOISE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM activity_background_noise;")"
MANUAL_MESSAGE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM manual_message_discoveries;")"
MANUAL_FIELD_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM manual_field_discoveries;")"
TRAINING_SESSION_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM training_sessions;")"
BASELINE_COUNT="$(sqlite3 -readonly "$DB" "SELECT COUNT(*) FROM vehicle_baselines;")"
LATEST_ANALYSIS="$(sqlite3 -readonly "$DB" "SELECT COALESCE(status, 'none') FROM signal_analysis_runs ORDER BY id DESC LIMIT 1;")"

cat > "$STAGE/README.txt" <<EOF
CAN Intelligence dataset export
================================

Exported at (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)
Database schema version: $SCHEMA_VERSION
Raw CAN frames: $FRAME_COUNT
Maximum frame ID: $MAX_FRAME_ID
Frame CSV chunks: $CHUNK_COUNT
Networks: $NETWORK_COUNT
Capture sessions: $CAPTURE_COUNT
Discovered messages: $MESSAGE_COUNT
Signal candidates across all analysis runs: $CANDIDATE_COUNT
Manual activity sessions: $ACTIVITY_SESSION_COUNT
Manual background-noise exclusions: $BACKGROUND_NOISE_COUNT
Manual message discoveries: $MANUAL_MESSAGE_COUNT
Manual field discoveries: $MANUAL_FIELD_COUNT
Historical training sessions: $TRAINING_SESSION_COUNT
Historical vehicle baselines: $BASELINE_COUNT
Latest signal-analysis status: ${LATEST_ANALYSIS:-none}

Contents
--------
frames-*.csv.gz
  Complete raw frame history, ordered by frame_id within each file.
  Data payloads are represented as uppercase hexadecimal strings.
  CAN IDs are represented as hexadecimal strings (for example, 0x123).
  Frame IDs are retained so the chunks can be reassembled in order.

schema-versions.csv
networks.csv
captures.csv
activity-sessions.csv
activity-background-noise.csv
manual-message-discoveries.csv
manual-field-discoveries.csv
messages.csv
message-dlc-stats.csv
signals.csv
observations.csv
interpretations.csv
training-sessions.csv
training-phases.csv
vehicle-baselines.csv
bitrate-sweeps.csv
bitrate-sweep-results.csv
signal-context-observations.csv
legacy-signal-activity-hidden.csv
legacy-signal-activity-background-noise.csv
signal-analysis-runs.csv
signal-analysis-message-state.csv
signal-candidates.csv

All CSV files include a header row. Empty tables still produce a header-only
CSV file. Timestamps and payloads are exported as stored in the database.

Privacy
------
This dataset contains vehicle-specific CAN telemetry and timestamps that may
reveal when the vehicle was used. Keep this export in a private repository.
Do not add the live SQLite database, credentials, Wi-Fi details, or unrelated
personal files.

The export is read-only: a consistent SQLite online-backup snapshot is taken
while the live receiver continues running. The source database and vehicle CAN
network are not modified or paused.
EOF

rm -f "$SNAPSHOT_DB" "$SNAPSHOT_DB-wal" "$SNAPSHOT_DB-shm"

(
  cd "$STAGE"
  sha256sum ./*.csv ./*.csv.gz README.txt > SHA256SUMS
)

mv "$STAGE" "$EXPORT_PATH"
trap - EXIT

printf '\nExport complete.\n'
printf 'Location: %s\n' "$EXPORT_PATH"
printf 'Raw frames: %s\n' "$FRAME_COUNT"
printf 'Compressed frame files: %s\n' "$CHUNK_COUNT"
printf '\nReview the export before uploading it to a private GitHub repository.\n'
