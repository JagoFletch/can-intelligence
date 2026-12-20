package main

import (
	"net/http"
	"time"
)

type receiverDiagnostic struct {
	Interface       string `json:"interface"`
	Network         string `json:"network"`
	NetworkType     string `json:"network_type"`
	Applicable      bool   `json:"applicable"`
	AdapterStatus   string `json:"adapter_status"`
	AdapterError    string `json:"adapter_error,omitempty"`
	InterfaceExists bool   `json:"interface_exists"`
	InterfaceUp     bool   `json:"interface_up"`
	InterfaceState  string `json:"interface_state"`
	Bitrate         int    `json:"bitrate"`
	ListenOnly      bool   `json:"listen_only"`
	ReceiverRunning bool   `json:"receiver_running"`
	CaptureID       int64  `json:"capture_id"`
	CaptureStarted  string `json:"capture_started_at"`
	FramesReceived  int64  `json:"frames_received"`
	FramesSaved     int64  `json:"frames_saved"`
	LastFrameAt     string `json:"last_frame_at"`
	LastFrameAgeMS  *int64 `json:"last_frame_age_ms"`
	CaptureError    string `json:"capture_error,omitempty"`
	State           string `json:"state"`
	StateReason     string `json:"state_reason,omitempty"`
}

func receiverDiagnosticState(d receiverDiagnostic) string {
	if !d.Applicable {
		return "not_applicable"
	}
	if d.CaptureError != "" {
		return "fault"
	}
	if !d.InterfaceExists {
		return "fault"
	}
	if d.NetworkType == "physical" {
		if d.AdapterStatus != "verified" {
			return "fault"
		}
		if d.Bitrate == 0 {
			return "waiting"
		}
		if !d.InterfaceUp {
			return "fault"
		}
		if !d.ListenOnly {
			return "fault"
		}
	} else if !d.InterfaceUp {
		return "fault"
	}
	if !d.ReceiverRunning {
		return "waiting"
	}
	if d.FramesReceived == 0 {
		return "no_traffic"
	}
	return "receiving"
}

func (a *App) handleReceiverDiagnostics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}

	mode, modeErr := readMileageMode()
	if modeErr != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": modeErr.Error()})
		return
	}
	sources, err := captureSourcesForMode(mode)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if mode == "VAN" {
		sources, err = confirmedMSCANSource(a.db, sources)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Could not load confirmed MS-CAN bitrate: " + err.Error()})
			return
		}
	}

	receivers := make([]receiverDiagnostic, 0, len(sources))
	now := time.Now()
	for _, source := range sources {
		d := receiverDiagnostic{
			Interface: source.interfaceName,
			Network: source.networkName,
			NetworkType: source.networkType,
			Applicable: true,
			AdapterStatus: "not_applicable",
			InterfaceState: "not_present",
			Bitrate: source.bitrate,
		}

		if source.networkType == "physical" {
			d.AdapterStatus = "missing"
			if d.InterfaceExists = canInterfacePresentFor(source.interfaceName); d.InterfaceExists {
				if identityErr := verifyCANAdapterIdentity(source.interfaceName); identityErr != nil {
					d.AdapterStatus = "unverified"
					d.AdapterError = identityErr.Error()
				} else {
					d.AdapterStatus = "verified"
				}
				d.InterfaceUp = canInterfaceUpFor(source.interfaceName)
				if d.InterfaceUp {
					d.InterfaceState = "up"
				} else {
					d.InterfaceState = "down"
				}
				if details, detailsErr := canInterfaceDetailsFor(source.interfaceName); detailsErr == nil {
					d.ListenOnly = canDetailsAreSafeAtBitrate(details, source.bitrate)
				}
			}
		} else {
			d.InterfaceExists = interfaceIsPresent(source.interfaceName)
			d.InterfaceUp = d.InterfaceExists && interfaceIsUp(source.interfaceName)
			if d.InterfaceUp {
				d.InterfaceState = "up"
			} else if d.InterfaceExists {
				d.InterfaceState = "down"
			}
		}

		if a.capture != nil {
			status := a.capture.getStatusForInterface(source.interfaceName)
			d.ReceiverRunning = status.Running
			d.CaptureID = status.CaptureID
			d.CaptureStarted = status.StartedAt
			d.FramesReceived = status.FramesReceived
			d.FramesSaved = status.FramesSaved
			d.LastFrameAt = status.LastFrameAt
			d.CaptureError = status.Error
			if status.LastFrameAt != "" {
				if stamp, parseErr := time.Parse(time.RFC3339Nano, status.LastFrameAt); parseErr == nil {
					age := now.Sub(stamp).Milliseconds()
					if age < 0 { age = 0 }
					d.LastFrameAgeMS = &age
				}
			}
		}

		d.State = receiverDiagnosticState(d)
		switch d.State {
		case "fault":
			switch {
			case d.CaptureError != "":
				d.StateReason = d.CaptureError
			case d.NetworkType == "physical" && d.AdapterStatus != "verified":
				d.StateReason = d.AdapterError
				if d.StateReason == "" { d.StateReason = "Approved adapter is not present or verified" }
			case !d.InterfaceExists:
				d.StateReason = "CAN interface is not present"
			case !d.InterfaceUp:
				d.StateReason = "CAN interface is DOWN"
			case d.NetworkType == "physical" && !d.ListenOnly:
				d.StateReason = "Listen-only configuration is not verified"
			}
		case "waiting":
			if source.networkType == "physical" && source.bitrate == 0 {
				d.StateReason = "MS-CAN bitrate has not been confirmed; interface is intentionally kept DOWN"
			} else {
				d.StateReason = "Capture process is not running"
			}
		case "no_traffic":
			d.StateReason = "Capture process is running but has not received a frame"
		}
		receivers = append(receivers, d)
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"mode": mode,
		"server_time": now.UTC().Format(time.RFC3339Nano),
		"receivers": receivers,
	})
}
