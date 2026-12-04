package main

import (
	"database/sql"
	"fmt"
)

type vehicleBaselineRecord struct {
	ID                int64  `json:"id"`
	TrainingSessionID int64  `json:"training_session_id"`
	CaptureID         int64  `json:"capture_id"`
	NetworkID         int64  `json:"network_id"`
	Interface         string `json:"interface"`
	Bitrate           int64  `json:"bitrate"`
	StartedAt         string `json:"started_at"`
	CompletedAt       string `json:"completed_at"`
	FrameCount        int64  `json:"frame_count"`
	DistinctCANIDs    int64  `json:"distinct_can_ids"`
}

func vehicleBaselineRecorded(db *sql.DB) (bool, error) {
	var recorded int
	err := db.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM vehicle_baselines
		WHERE frame_count > 0 AND distinct_can_ids > 0
	)`).Scan(&recorded)
	if err != nil {
		return false, fmt.Errorf("cannot check saved vehicle baseline: %w", err)
	}
	return recorded == 1, nil
}

func latestVehicleBaseline(db *sql.DB) (*vehicleBaselineRecord, error) {
	var result vehicleBaselineRecord
	err := db.QueryRow(`
		SELECT id, training_session_id, capture_id, network_id, interface, bitrate,
		       started_at, completed_at, frame_count, distinct_can_ids
		FROM vehicle_baselines
		ORDER BY id DESC
		LIMIT 1
	`).Scan(
		&result.ID, &result.TrainingSessionID, &result.CaptureID,
		&result.NetworkID, &result.Interface, &result.Bitrate, &result.StartedAt,
		&result.CompletedAt, &result.FrameCount, &result.DistinctCANIDs,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cannot load saved vehicle baseline: %w", err)
	}
	return &result, nil
}
