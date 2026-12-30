package main

import (
	"context"
	"net/http"
	"os/exec"
	"strings"
	"time"
)

type diagnosticCommandResult struct {
	Output string `json:"output"`
	Error  string `json:"error,omitempty"`
}

func diagnosticCommand(ctx context.Context, name string, args ...string) diagnosticCommandResult {
	cmd := exec.CommandContext(ctx, name, args...)
	output, err := cmd.CombinedOutput()
	result := diagnosticCommandResult{Output: strings.TrimSpace(string(output))}
	if err != nil {
		result.Error = err.Error()
	}
	return result
}

func (a *App) handleDiagnosticReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()

	report := map[string]interface{}{
		"generated_at": time.Now().UTC().Format(time.RFC3339),
		"application": map[string]interface{}{
			"health":  "ok",
			"capture": a.capture.getStatus(),
			"capture_networks": map[string]CaptureStatus{
				"HS-CAN":      a.capture.getStatusForInterface("can0"),
				"MS-CAN":      a.capture.getStatusForInterface("can1"),
				"Virtual CAN": a.capture.getStatusForInterface("vcan0"),
			},
		},
		"adapter_identity": map[string]string{
			"HS-CAN": adapterIdentityDiagnostic("can0"),
			"MS-CAN": adapterIdentityDiagnostic("can1"),
		},
		"commands": map[string]diagnosticCommandResult{},
		"database": map[string]interface{}{},
	}

	mode, modeErr := selectedCaptureSource()
	if modeErr != nil {
		report["mode_error"] = modeErr.Error()
	} else {
		report["mode"] = map[string]interface{}{
			"selected":           mode.mode,
			"interface":          mode.interfaceName,
			"network_type":       mode.networkType,
			"network_name":       mode.networkName,
			"configured_bitrate": mode.bitrate,
		}
	}

	commands := map[string][]string{
		"usb_devices":            {"lsusb"},
		"hs_can_interface":       {"ip", "-details", "link", "show", "can0"},
		"ms_can_interface":       {"ip", "-details", "link", "show", "can1"},
		"virtual_interface":      {"ip", "-details", "link", "show", "vcan0"},
		"hs_can_counters":        {"ip", "-s", "link", "show", "can0"},
		"ms_can_counters":        {"ip", "-s", "link", "show", "can1"},
		"hs_can_driver":          {"ethtool", "-i", "can0"},
		"ms_can_driver":          {"ethtool", "-i", "can1"},
		"service":                {"systemctl", "show", "can-intelligence", "--no-pager", "--property=ActiveState,SubState,MainPID,ExecMainStatus"},
		"recent_application_log": {"journalctl", "-u", "can-intelligence", "-n", "35", "--no-pager", "--output=short-iso"},
		"operating_mode":         {"sh", "-c", "if [ -e /etc/mileage-can-mode ]; then cat /etc/mileage-can-mode; else echo PHYSICAL; fi"},
		"network_mode":           {"cat", "/run/mileage-network-mode"},
	}
	commandResults := make(map[string]diagnosticCommandResult, len(commands))
	for key, command := range commands {
		if ctx.Err() != nil {
			commandResults[key] = diagnosticCommandResult{Error: "report time limit reached"}
			continue
		}
		commandResults[key] = diagnosticCommand(ctx, command[0], command[1:]...)
	}
	report["commands"] = commandResults

	counts := map[string]string{
		"raw_frames":                  "SELECT COUNT(*) FROM can_frames",
		"captures":                    "SELECT COUNT(*) FROM captures",
		"open_captures":               "SELECT COUNT(*) FROM captures WHERE ended_at IS NULL",
		"messages":                    "SELECT COUNT(*) FROM can_messages",
		"activity_sessions":           "SELECT COUNT(*) FROM activity_sessions",
		"active_activity_sessions":    "SELECT COUNT(*) FROM activity_sessions WHERE status='active'",
		"background_noise_exclusions": "SELECT COUNT(*) FROM activity_background_noise",
		"manual_message_discoveries":  "SELECT COUNT(*) FROM manual_message_discoveries",
		"manual_field_discoveries":    "SELECT COUNT(*) FROM manual_field_discoveries",
		"schema_version":              "SELECT COALESCE(MAX(version),0) FROM schema_version",
	}
	database := map[string]interface{}{}
	for key, query := range counts {
		var value int64
		if err := a.db.QueryRowContext(ctx, query).Scan(&value); err != nil {
			database[key] = map[string]string{"error": err.Error()}
		} else {
			database[key] = value
		}
	}
	var integrity string
	if err := a.db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&integrity); err != nil {
		database["quick_check"] = err.Error()
	} else {
		database["quick_check"] = integrity
	}
	report["database"] = database

	w.Header().Set("Content-Disposition", "attachment; filename=can-intelligence-diagnostic-report.json")
	writeJSON(w, http.StatusOK, report)
}

func adapterIdentityDiagnostic(interfaceName string) string {
	if err := verifyCANAdapterIdentity(interfaceName); err != nil {
		return err.Error()
	}
	return "verified"
}
