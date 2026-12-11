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
printf 'Taking a consistent SQLite snapshot (live CAN reception continues)...\\n'
sqlite3 -readonly "$SOURCE_DB" ".backup '$SNAPSHOT_DB'" || fail "Could not create a consistent SQLite snapshot"
DB="$SNAPSHOT_DB"

export_csv() {
  local filename="$1"
  local query="$2"
  sqlite3 -readonly -header -csv "$DB" "$query" > "$STAGE/$filename"
}

printf 'Exporting capture and network metadata...\n'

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
Latest signal-analysis status: ${LATEST_ANALYSIS:-none}

Contents
--------
frames-*.csv.gz
  Complete raw frame history, ordered by frame_id within each file.
  Data payloads are represented as uppercase hexadecimal strings.
  CAN IDs are represented as hexadecimal strings (for example, 0x123).
  Frame IDs are retained so the chunks can be reassembled in order.

networks.csv
captures.csv
messages.csv
message-dlc-stats.csv
signals.csv
observations.csv
interpretations.csv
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
