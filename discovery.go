package main

import (
	"database/sql"
	"fmt"
	"time"
)

func updateMessageDiscovery(tx *sql.Tx, networkID int64, frame parsedCANFrame) error {
	if networkID <= 0 {
		return fmt.Errorf("invalid network ID: %d", networkID)
	}

	if frame.dlc < 0 || frame.dlc > 8 {
		return fmt.Errorf("invalid DLC: %d", frame.dlc)
	}

	timestamp := time.Unix(0, frame.timestampNS).UTC()
	timestampText := timestamp.Format(time.RFC3339Nano)

	// Fixed-width timestamps make chronological text comparisons reliable.
	dlcTimestamp := timestamp.Format("2006-01-02T15:04:05.000000000Z")

	extended := 0
	if frame.extended {
		extended = 1
	}

	_, err := tx.Exec(`
		INSERT INTO can_messages (
			network_id, can_id, is_extended,
			first_seen, last_seen, total_frames,
			first_seen_ns, last_seen_ns
		)
		VALUES (?, ?, ?, ?, ?, 1, ?, ?)
		ON CONFLICT(network_id, can_id, is_extended)
		DO UPDATE SET
			first_seen = CASE
				WHEN can_messages.first_seen_ns IS NULL
				  OR excluded.first_seen_ns < can_messages.first_seen_ns
				THEN excluded.first_seen
				ELSE can_messages.first_seen
			END,
			last_seen = CASE
				WHEN can_messages.last_seen_ns IS NULL
				  OR excluded.last_seen_ns > can_messages.last_seen_ns
				THEN excluded.last_seen
				ELSE can_messages.last_seen
			END,
			total_frames = can_messages.total_frames + 1,
			first_seen_ns = CASE
				WHEN can_messages.first_seen_ns IS NULL
				  OR excluded.first_seen_ns < can_messages.first_seen_ns
				THEN excluded.first_seen_ns
				ELSE can_messages.first_seen_ns
			END,
			last_seen_ns = CASE
				WHEN can_messages.last_seen_ns IS NULL
				  OR excluded.last_seen_ns > can_messages.last_seen_ns
				THEN excluded.last_seen_ns
				ELSE can_messages.last_seen_ns
			END
	`,
		networkID,
		frame.canID,
		extended,
		timestampText,
		timestampText,
		frame.timestampNS,
		frame.timestampNS,
	)
	if err != nil {
		return fmt.Errorf("cannot update CAN message catalogue: %w", err)
	}

	var messageID int64
	if err := tx.QueryRow(`
		SELECT id
		FROM can_messages
		WHERE network_id = ?
		  AND can_id = ?
		  AND is_extended = ?
	`, networkID, frame.canID, extended).Scan(&messageID); err != nil {
		return fmt.Errorf("cannot find updated CAN message: %w", err)
	}

	_, err = tx.Exec(`
		INSERT INTO message_dlc_stats (
			message_id, dlc, frame_count, first_seen, last_seen
		)
		VALUES (?, ?, 1, ?, ?)
		ON CONFLICT(message_id, dlc)
		DO UPDATE SET
			frame_count = message_dlc_stats.frame_count + 1,
			first_seen = MIN(message_dlc_stats.first_seen, excluded.first_seen),
			last_seen = MAX(message_dlc_stats.last_seen, excluded.last_seen)
	`,
		messageID,
		frame.dlc,
		dlcTimestamp,
		dlcTimestamp,
	)
	if err != nil {
		return fmt.Errorf("cannot update CAN message DLC statistics: %w", err)
	}

	return nil
}
