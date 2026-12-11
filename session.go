package main

import (
	"database/sql"
	"fmt"
	"time"
)

const interruptedCaptureMarker = "[interrupted by application restart]"

// recoverInterruptedCaptures closes database records left open by an earlier
// application process. A newly started process cannot still own those sessions.
func recoverInterruptedCaptures(db *sql.DB) error {
	_, err := db.Exec(
		`UPDATE captures
		 SET ended_at = ?,
		     frame_count = (SELECT COUNT(*) FROM can_frames WHERE capture_id = captures.id),
		     description = CASE
		       WHEN COALESCE(description, '') = '' THEN ?
		       WHEN instr(description, ?) > 0 THEN description
		       ELSE description || ' ' || ?
		     END
		 WHERE ended_at IS NULL`,
		time.Now().UTC().Format(time.RFC3339Nano),
		interruptedCaptureMarker,
		interruptedCaptureMarker,
		interruptedCaptureMarker,
	)
	if err != nil {
		return fmt.Errorf("cannot mark interrupted capture sessions: %w", err)
	}
	return nil
}
