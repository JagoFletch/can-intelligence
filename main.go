package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

const (
	listenAddress = "0.0.0.0:8090"
	defaultDB     = "/var/lib/can-intelligence/can-intelligence.db"
)

type App struct {
	db       *sql.DB
	capture  *CaptureManager
	analysis *SignalAnalysisManager
	training *TrainingManager

	relationshipMu sync.Mutex
	relationshipCacheRunID int64
	relationshipCacheValid bool
	relationshipCache []signalRelationship
}

type Status struct {
	AdapterConnected       bool   `json:"adapter_connected"`
	AdapterName            string `json:"adapter_name"`
	InterfaceExists        bool   `json:"interface_exists"`
	InterfaceState         string `json:"interface_state"`
	InterfaceDetails       string `json:"interface_details"`
	CaptureStatus          string `json:"capture_status"`
	DatabaseFrames         int64  `json:"database_frames"`
	DatabaseCaptures       int64  `json:"database_captures"`
	DatabaseSignals        int64  `json:"database_signals"`
	DatabaseMessages       int64  `json:"database_messages"`
	ServerTime             string `json:"server_time"`
	Mode                   string `json:"mode"`
	CaptureInterface       string `json:"capture_interface"`
	NetworkType            string `json:"network_type"`
	ModeError              string `json:"mode_error,omitempty"`
	CaptureInterfaceExists bool   `json:"capture_interface_exists"`
	CaptureInterfaceUp     bool   `json:"capture_interface_up"`
	CaptureInterfaceState  string `json:"capture_interface_state"`
}

func main() {
	dbPath := os.Getenv("CAN_INTELLIGENCE_DB")
	if dbPath == "" {
		dbPath = defaultDB
	}

	if err := os.MkdirAll("/var/lib/can-intelligence", 0750); err != nil {
		log.Fatalf("Cannot create database directory: %v", err)
	}

	db, err := sql.Open("sqlite3", dbPath+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		log.Fatalf("Cannot open database: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(1)

	if err := initialiseDatabase(db); err != nil {
		log.Fatalf("Cannot initialise database: %v", err)
	}
	if err := recoverInterruptedCaptures(db); err != nil {
		log.Fatalf("Cannot recover interrupted capture sessions: %v", err)
	}
	if err := recoverInterruptedActivitySessions(db); err != nil {
		log.Fatalf("Cannot recover interrupted activity sessions: %v", err)
	}

	captureManager := NewCaptureManager(db)
	app := &App{db: db, capture: captureManager}

	receiverContext, receiverCancel := context.WithCancel(context.Background())
	receiverDone := make(chan struct{})
	go func() {
		defer close(receiverDone)
		app.runReceiverSupervisor(receiverContext)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/", app.handleHome)
	mux.HandleFunc("/api/health", app.handleHealth)
	mux.HandleFunc("/api/diagnostics/report", app.handleDiagnosticReport)
	mux.HandleFunc("/api/status", app.handleStatus)
	mux.HandleFunc("/api/can/status", app.handleCANStatus)
	mux.HandleFunc("/api/capture/status", app.capture.handleCaptureStatus)
	mux.HandleFunc("/api/capture/frames", app.capture.handleRecentFrames)
	mux.HandleFunc("/api/activity-sessions", app.handleActivitySessions)
	mux.HandleFunc("/api/activity-sessions/start", app.handleActivitySessionStart)
	mux.HandleFunc("/api/activity-sessions/end", app.handleActivitySessionEnd)
	mux.HandleFunc("/api/activity-sessions/activity", app.handleRawActivity)
	mux.HandleFunc("/api/activity-sessions/background-noise", app.handleManualBackgroundNoise)
	mux.HandleFunc("/api/discoveries/manual-messages", app.handleManualMessageDiscoveries)
	mux.HandleFunc("/api/discoveries/manual-fields", app.handleManualFieldDiscoveries)
	mux.HandleFunc("/api/database/summary", app.handleDatabaseSummary)
	mux.HandleFunc("/api/database/captures", app.handleDatabaseCaptures)
	mux.HandleFunc("/api/database/frames", app.handleDatabaseFrames)

	server := &http.Server{
		Addr:              listenAddress,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("CAN Intelligence starting")
	log.Printf("Database: %s", dbPath)
	log.Printf("Web interface: http://0.0.0.0:8090")

	serverErrors := make(chan error, 1)
	go func() {
		serverErrors <- server.ListenAndServe()
	}()

	shutdown := func(reason string) {
		log.Printf("Shutting down CAN Intelligence: %s", reason)
		receiverCancel()
		select {
		case <-receiverDone:
		case <-time.After(6 * time.Second):
			log.Printf("Receiver supervisor did not stop within six seconds")
		}

		shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownContext); err != nil {
			log.Printf("HTTP server shutdown did not complete cleanly: %v", err)
			_ = server.Close()
		}

		if captureManager.hasActiveSession() {
			captureStatus := captureManager.getStatus()
			if err := captureManager.stopAndWait(); err != nil {
				log.Printf("Could not confirm capture finalisation; leaving %s untouched: %v", captureStatus.Interface, err)
			} else if captureStatus.Interface == "can0" {
				output, err := canCommand("link", "set", "can0", "down")
				if err != nil {
					log.Printf("Could not bring can0 DOWN during shutdown: %s (%v)", output, err)
				}
			}
		}
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)

	select {
	case received := <-signals:
		shutdown(received.String())
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			shutdown("HTTP server failure")
			log.Fatalf("Web server failed: %v", err)
		}
	}
}

func initialiseDatabase(db *sql.DB) error {
	schema := `
	CREATE TABLE IF NOT EXISTS captures (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		started_at TEXT NOT NULL,
		ended_at TEXT,
		interface TEXT NOT NULL,
		bitrate INTEGER,
		mode TEXT NOT NULL DEFAULT 'listen-only',
		description TEXT,
		frame_count INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS can_frames (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		capture_id INTEGER,
		timestamp TEXT NOT NULL,
		interface TEXT NOT NULL,
		can_id INTEGER NOT NULL,
		is_extended INTEGER NOT NULL DEFAULT 0,
		is_remote INTEGER NOT NULL DEFAULT 0,
		is_error INTEGER NOT NULL DEFAULT 0,
		dlc INTEGER NOT NULL,
		data BLOB NOT NULL,
		FOREIGN KEY(capture_id) REFERENCES captures(id)
	);

	CREATE INDEX IF NOT EXISTS idx_frames_capture
	ON can_frames(capture_id);

	CREATE INDEX IF NOT EXISTS idx_frames_canid
	ON can_frames(can_id);

	CREATE INDEX IF NOT EXISTS idx_frames_timestamp
	ON can_frames(timestamp);

	CREATE TABLE IF NOT EXISTS networks (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL,
		interface TEXT,
		bitrate INTEGER,
		description TEXT,
		created_at TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS can_messages (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		network_id INTEGER,
		can_id INTEGER NOT NULL,
		first_seen TEXT,
		last_seen TEXT,
		total_frames INTEGER NOT NULL DEFAULT 0,
		average_frequency REAL,
		description TEXT,
		confidence REAL NOT NULL DEFAULT 0,
		UNIQUE(network_id, can_id),
		FOREIGN KEY(network_id) REFERENCES networks(id)
	);

	CREATE TABLE IF NOT EXISTS signals (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		message_id INTEGER NOT NULL,
		name TEXT,
		start_bit INTEGER NOT NULL,
		bit_length INTEGER NOT NULL,
		byte_order TEXT,
		signed INTEGER NOT NULL DEFAULT 0,
		scale REAL NOT NULL DEFAULT 1,
		offset REAL NOT NULL DEFAULT 0,
		unit TEXT,
		minimum REAL,
		maximum REAL,
		confidence REAL NOT NULL DEFAULT 0,
		FOREIGN KEY(message_id) REFERENCES can_messages(id)
	);

	CREATE TABLE IF NOT EXISTS interpretations (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		entity_type TEXT NOT NULL,
		entity_id INTEGER NOT NULL,
		interpretation TEXT NOT NULL,
		category TEXT,
		confidence REAL NOT NULL DEFAULT 0,
		evidence TEXT,
		created_at TEXT NOT NULL,
		supersedes_id INTEGER,
		FOREIGN KEY(supersedes_id) REFERENCES interpretations(id)
	);

	CREATE TABLE IF NOT EXISTS observations (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		message_id INTEGER,
		signal_id INTEGER,
		observed_at TEXT NOT NULL,
		observation_type TEXT NOT NULL,
		value TEXT,
		context TEXT,
		FOREIGN KEY(message_id) REFERENCES can_messages(id),
		FOREIGN KEY(signal_id) REFERENCES signals(id)
	);

	CREATE TABLE IF NOT EXISTS schema_version (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL
	);

	INSERT OR IGNORE INTO schema_version(version, applied_at)
	VALUES (1, datetime('now'));
	`

	_, err := db.Exec(schema)
	if err != nil {
		return err
	}
	if err := applyMigrations(db); err != nil {
		return err
	}
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS vehicle_baselines (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			training_session_id INTEGER NOT NULL UNIQUE,
			capture_id INTEGER NOT NULL,
			network_id INTEGER NOT NULL,
			interface TEXT NOT NULL,
			bitrate INTEGER NOT NULL,
			started_at TEXT NOT NULL,
			completed_at TEXT NOT NULL,
			frame_count INTEGER NOT NULL CHECK(frame_count > 0),
			distinct_can_ids INTEGER NOT NULL CHECK(distinct_can_ids > 0),
			FOREIGN KEY(training_session_id) REFERENCES training_sessions(id),
			FOREIGN KEY(capture_id) REFERENCES captures(id),
			FOREIGN KEY(network_id) REFERENCES networks(id)
		);
		CREATE INDEX IF NOT EXISTS idx_vehicle_baselines_completed
		ON vehicle_baselines(completed_at DESC);
	`)
	return err
}

func (a *App) handleHome(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	fmt.Fprint(w, pageHTML)
}

func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "ok",
		"time":   time.Now().Format(time.RFC3339),
	})
}

func (a *App) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	status := Status{
		AdapterName:   "CANable V2 (gs_usb)",
		CaptureStatus: "Not running",
		ServerTime:    time.Now().Format(time.RFC3339),
	}

	usbOutput := commandOutput(ctx, "lsusb")
	status.AdapterConnected = strings.Contains(usbOutput, "1d50:606f")

	// Physical CANable interface: always report can0 here.
	_, statErr := os.Stat("/sys/class/net/can0")
	status.InterfaceExists = statErr == nil
	if status.InterfaceExists {
		if data, err := os.ReadFile("/sys/class/net/can0/operstate"); err == nil {
			status.InterfaceState = strings.TrimSpace(string(data))
		}
		status.InterfaceDetails = commandOutput(ctx, "ip", "-details", "link", "show", "can0")
	} else {
		status.InterfaceState = "Not present"
	}

	// Selected capture source: vcan0 in HOME, can0 in VAN.
	source, sourceErr := selectedCaptureSource()
	if sourceErr != nil {
		status.Mode = "Unavailable"
		status.ModeError = sourceErr.Error()
		status.CaptureInterfaceState = "Unavailable"
	} else {
		status.CaptureInterface = source.interfaceName
		status.NetworkType = source.networkType
		status.Mode = source.mode

		interfacePath := "/sys/class/net/" + source.interfaceName
		_, statErr := os.Stat(interfacePath)
		status.CaptureInterfaceExists = statErr == nil
		status.CaptureInterfaceUp = status.CaptureInterfaceExists && interfaceIsUp(source.interfaceName)

		if status.CaptureInterfaceExists {
			if data, err := os.ReadFile(interfacePath + "/operstate"); err == nil {
				status.CaptureInterfaceState = strings.TrimSpace(string(data))
			}
		} else {
			status.CaptureInterfaceState = "Not present"
		}
	}

	counts := []struct {
		query string
		dest  *int64
	}{
		{"SELECT COUNT(*) FROM can_frames", &status.DatabaseFrames},
		{"SELECT COUNT(*) FROM captures", &status.DatabaseCaptures},
		{"SELECT COUNT(*) FROM signals", &status.DatabaseSignals},
		{"SELECT COUNT(*) FROM can_messages", &status.DatabaseMessages},
	}

	for _, item := range counts {
		if err := a.db.QueryRow(item.query).Scan(item.dest); err != nil {
			log.Printf("Database status query failed: %v", err)
		}
	}

	writeJSON(w, http.StatusOK, status)
}

func commandOutput(ctx context.Context, name string, args ...string) string {
	cmd := exec.CommandContext(ctx, name, args...)
	output, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(output))
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("JSON response error: %v", err)
	}
}

// Kept for the next development stage, when capture configuration is added.
func parseInteger(value string) int {
	n, _ := strconv.Atoi(value)
	return n
}

const pageHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#101820">
<title>CAN Intelligence</title>
<style>
:root {
  color-scheme: dark;
  --bg:#101820; --panel:#192630; --panel2:#202f3a;
  --line:#30434f; --text:#edf3f6; --muted:#9babb5;
  --accent:#55c5ad; --blue:#77b9e8; --orange:#e5b46b;
  --red:#e17b7b;
}
* { box-sizing:border-box }
body {
  margin:0; background:var(--bg); color:var(--text);
  font-family:system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;
  font-size:14px;
}
header {
  padding:19px 22px; border-bottom:1px solid var(--line);
  display:flex; align-items:center; justify-content:space-between;
  gap:15px; background:#131f28;
}
.site-top { position:sticky; top:0; z-index:10; }
.brand { display:flex; align-items:center; gap:12px }
.logo {
  width:39px;height:39px;border-radius:11px;background:#244b4b;
  display:grid;place-items:center;color:var(--accent);font-size:21px;
}
h1 {font-size:18px;margin:0;font-weight:680;letter-spacing:.2px}
.subtitle {color:var(--muted);font-size:12px;margin-top:3px}
.header-status {color:var(--muted);font-size:12px;text-align:right}
main {max-width:1100px;margin:auto;padding:25px 20px 50px}
.eyebrow {font-size:11px;letter-spacing:1.5px;color:var(--accent);font-weight:700}
h2 {font-size:23px;margin:7px 0 5px}
.intro {color:var(--muted);margin:0 0 23px;line-height:1.5}
.section-title {
  font-size:13px;letter-spacing:.7px;text-transform:uppercase;
  color:var(--muted);margin:25px 0 12px;font-weight:700;
}
.grid {display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px}
.card {
  background:var(--panel);border:1px solid var(--line);
  border-radius:12px;padding:16px;min-width:0;
}
.metric-label {font-size:11px;color:var(--muted);letter-spacing:.6px;text-transform:uppercase}
.metric-value {font-size:23px;font-weight:700;margin-top:9px;overflow-wrap:anywhere}
.metric-note {font-size:12px;color:var(--muted);margin-top:5px}
.dot {display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--muted);margin-right:7px}
.dot.good {background:var(--accent);box-shadow:0 0 9px #55c5ad55}
.dot.warn {background:var(--orange)}
.dot.bad {background:var(--red)}
.panel {
  background:var(--panel);border:1px solid var(--line);
  border-radius:12px;overflow:hidden;margin-top:12px;
}
.panel-head {
  padding:15px 17px;border-bottom:1px solid var(--line);
  display:flex;justify-content:space-between;align-items:center;gap:10px;
}
.panel-head strong {font-size:14px}
.panel-body {padding:17px}
.status-row {
  display:flex;justify-content:space-between;gap:15px;
  padding:11px 0;border-bottom:1px solid #30434f88;
}
.status-row:last-child {border:0}
.status-row span:first-child {color:var(--muted)}
.status-row span:last-child {text-align:right;overflow-wrap:anywhere}
nav {
  display:flex;gap:7px;overflow-x:auto;padding:13px 20px;
  background:#131f28;border-bottom:1px solid var(--line);
}
nav button {
  border:1px solid transparent;background:transparent;color:var(--muted);
  border-radius:8px;padding:9px 12px;white-space:nowrap;font:inherit;
}
nav button.active {background:#24413f;color:var(--accent);border-color:#35625c}
button {cursor:pointer}
.notice {
  border:1px solid #66553b;background:#332c22;color:#e9c895;
  border-radius:10px;padding:13px 15px;line-height:1.5;margin-top:15px;
}
.placeholder {
  padding:25px;text-align:center;color:var(--muted);
  border:1px dashed var(--line);border-radius:10px;line-height:1.6;
}
.placeholder strong {display:block;color:var(--text);margin-bottom:5px}
pre {
  white-space:pre-wrap;overflow-wrap:anywhere;color:#b8d1d9;
  font:12px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace;
  background:#111c24;padding:13px;border-radius:8px;max-height:220px;overflow:auto;
}
footer {text-align:center;color:var(--muted);font-size:11px;margin-top:28px}
@media(max-width:700px) {
  header {padding:14px 16px}
  main {padding:20px 14px 40px}
  nav {padding:10px 12px}
  .grid {grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}
  .card {padding:13px}
  .metric-value {font-size:21px}
  h2 {font-size:21px}
}
@media(max-width:360px) {.grid {grid-template-columns:1fr 1fr}}

.discovery-details {
  margin:18px 0;
  border:1px solid var(--line);
  border-radius:12px;
  background:var(--panel);
  overflow:hidden;
}
.discovery-details > summary {
  cursor:pointer;
  list-style:none;
  padding:15px 17px;
  font-weight:700;
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:12px;
}
.discovery-details > summary::-webkit-details-marker { display:none; }
.discovery-details > summary::after { content:"+"; color:var(--accent); font-size:20px; line-height:1; }
.discovery-details[open] > summary { border-bottom:1px solid var(--line); }
.discovery-details[open] > summary::after { content:"−"; }
.discovery-details > .panel { margin:0; border:0; border-radius:0; }

.validation-controls {
  display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:10px; margin:14px 0;
}
.validation-controls label { display:flex; flex-direction:column; gap:6px; color:var(--muted); font-size:12px; }
.validation-controls input,.validation-controls select {
  width:100%; min-width:0; border:1px solid var(--line); border-radius:8px;
  padding:10px; background:var(--panel2); color:var(--text); font:inherit;
}
.validation-display {
  margin-top:14px; padding:16px; border:1px solid var(--line); border-radius:12px;
  background:#14222b; min-height:150px;
}
.validation-display-head { display:flex; justify-content:space-between; align-items:center; gap:12px; flex-wrap:wrap; }
.validation-current-value { font-size:22px; font-weight:800; font-variant-numeric:tabular-nums; }
.validation-binary-view { display:flex; align-items:center; gap:14px; margin:20px 0 10px; }
.validation-binary-square {
  width:58px; height:58px; border-radius:9px; border:2px solid #61727b;
  background:#293943; transition:background .12s,border-color .12s;
}
.validation-binary-square.active { background:#55c5ad; border-color:#8ce8d5; box-shadow:0 0 18px #55c5ad55; }
.validation-bar-track { height:30px; border-radius:7px; background:#293943; overflow:hidden; margin:24px 0 9px; }
.validation-bar-fill { height:100%; width:0%; background:linear-gradient(90deg,#377d76,#65d6bd); transition:width .12s; }
.validation-bar-scale { display:flex; justify-content:space-between; color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }
.validation-state-current {
  display:inline-flex; margin:18px 0 10px; padding:9px 14px; border-radius:8px;
  background:#244b4b; color:#8ce8d5; font-size:20px; font-weight:800;
}
.validation-state-history { display:flex; flex-wrap:wrap; gap:6px; }
.validation-state-chip { padding:4px 8px; border:1px solid var(--line); border-radius:20px; color:var(--muted); font-size:11px; }
.validation-actions { display:flex; flex-wrap:wrap; gap:10px; margin-top:14px; }
@media(max-width:700px) { .validation-controls { grid-template-columns:repeat(2,minmax(0,1fr)); } }
@media(max-width:420px) { .validation-controls { grid-template-columns:1fr; } .validation-actions button { width:100%; } }
.signal-activity-heading { display:flex; align-items:center; justify-content:space-between; gap:12px; margin-bottom:10px; }
.signal-activity-heading h2 { margin:3px 0 0; }
.signal-activity-live-state { color:var(--muted); font-size:12px; }
.signal-activity-toolbar { display:flex; flex-wrap:wrap; align-items:center; gap:8px; margin:12px 0; }
.signal-activity-toolbar input[type="search"] { flex:1 1 180px; min-width:0; padding:9px 11px; border:1px solid var(--line); border-radius:9px; background:var(--panel2); color:var(--text); font:inherit; }
.signal-activity-toggle { display:flex; align-items:center; gap:7px; color:var(--muted); font-size:11px; }
.signal-activity-filter-button { padding:8px 10px; border:1px solid var(--line); border-radius:8px; background:var(--panel2); color:var(--text); font:inherit; font-size:11px; white-space:nowrap; }
.signal-activity-filter-button[aria-pressed="true"] { border-color:#477b70; background:#24413f; color:var(--accent); }
.signal-activity-filter-button:disabled { opacity:.45; }
.signal-activity-hide-one { width:24px; height:24px; display:inline-grid; place-items:center; padding:0; border:0; background:transparent; color:var(--muted); font:inherit; font-size:20px; line-height:1; cursor:pointer; }
.signal-activity-hide-one:hover { color:var(--red); }
.signal-activity-list { display:grid; gap:2px; }
.signal-activity-row { min-height:42px; display:grid; grid-template-columns:minmax(0,1fr) minmax(110px,180px) 24px; gap:12px; align-items:center; padding:5px 8px; border-bottom:1px solid var(--line); cursor:pointer; transition:background .12s; }
.signal-activity-row:hover,.signal-activity-row:focus-visible { background:var(--panel2); outline:none; }
.signal-activity-row.recent .signal-activity-row-name { color:var(--accent); }
.signal-activity-row-name { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; font-size:12px; font-weight:600; }
.signal-activity-row-visual { display:flex; align-items:center; justify-content:flex-end; gap:9px; min-width:0; }
.signal-activity-value { font-size:12px; font-weight:700; font-variant-numeric:tabular-nums; text-align:right; }
.signal-activity-binary { display:block; flex:0 0 13px; width:13px; height:13px; border:1px solid #61727b; border-radius:3px; background:#293943; }
.signal-activity-binary.active { background:var(--accent); border-color:#8ce8d5; }
.signal-activity-track { display:block; width:68px; height:6px; border-radius:5px; background:#293943; overflow:hidden; }
.signal-activity-fill { display:block; height:100%; background:linear-gradient(90deg,#377d76,#65d6bd); }
.signal-activity-state { color:var(--accent); font-size:12px; }
.signal-activity-summary { margin:7px 0; font-size:11px; }
.signal-activity-row.hidden-signal { opacity:.58; }
.signal-activity-row.background-noise { opacity:.58; }
.signal-activity-row.background-noise .signal-activity-row-name::after { content:" · BACKGROUND"; color:var(--muted); font-size:9px; letter-spacing:.4px; }
.signal-activity-hide-one.is-hidden { width:auto; padding:0 5px; border:1px solid var(--line); border-radius:5px; font-size:9px; letter-spacing:.4px; cursor:default; }
body.validation-open { overflow:hidden; }
.validation-popover[hidden] { display:none; }
.validation-popover { position:fixed; inset:0; z-index:1000; display:grid; place-items:center; padding:18px; }
.validation-popover-scrim { position:absolute; inset:0; background:#0009; backdrop-filter:blur(3px); }
.validation-popover-panel { position:relative; z-index:1; width:min(680px,100%); max-height:min(88vh,850px); overflow:auto; padding:18px; border:1px solid var(--line); border-radius:16px; background:var(--panel); box-shadow:0 24px 80px #0008; }
.validation-popover-head { display:flex; align-items:center; justify-content:space-between; gap:12px; margin-bottom:14px; font-size:16px; }
.validation-popover-close { width:30px; height:30px; border:0; border-radius:50%; background:transparent; color:var(--muted); font-size:23px; cursor:pointer; }
.validation-popover-close:hover { background:var(--panel2); color:var(--text); }
.validation-candidate-hidden { display:none!important; }
.validation-popover-panel .panel-body { padding:0; }
@media(max-width:520px) { .signal-activity-row { grid-template-columns:minmax(0,1fr) minmax(86px,120px) 22px; gap:7px; } .signal-activity-track { width:45px; } .validation-popover { padding:8px; } .validation-popover-panel { padding:14px; max-height:94vh; } }
.function-grid { margin:12px 0 22px; }
.function-card { display:flex; flex-direction:column; gap:8px; min-height:145px; }
.function-card h3 { margin:0; font-size:15px; }
.function-card .function-count { font-size:24px; font-weight:750; }
.function-card .function-note { color:var(--muted); font-size:12px; line-height:1.45; }
.function-card .function-status {
  align-self:flex-start; border:1px solid #66553b; background:#332c22;
  color:#e9c895; border-radius:20px; padding:4px 8px; font-size:11px;
}


.control-grid {
  display:grid;
  grid-template-columns:repeat(3,minmax(0,1fr));
  gap:10px;
  margin-top:16px;
}

.action-button {
  border:1px solid var(--line);
  background:var(--panel2);
  color:var(--text);
  border-radius:9px;
  padding:13px 12px;
  font:inherit;
  font-weight:650;
  min-height:46px;
}

.action-button.primary {
  background:#244b4b;
  border-color:#35625c;
  color:var(--accent);
}

.action-button.danger {
  border-color:#704747;
  background:#392727;
  color:#efaaaa;
}

.action-button:disabled {
  opacity:.35;
  cursor:not-allowed;
}

.control-message {
  margin-top:14px;
  padding:12px;
  border:1px solid var(--line);
  border-radius:8px;
  color:var(--muted);
  line-height:1.5;
  overflow-wrap:anywhere;
}

.control-message.success {
  border-color:#35625c;
  color:var(--accent);
}

.control-message.error {
  border-color:#704747;
  color:#efaaaa;
}

@media(max-width:600px) {
  .control-grid {
    grid-template-columns:1fr;
  }
}


/* Focused, full-screen guided-training prompt */
#training-overlay {
  position:fixed; inset:0; z-index:1000;
  display:grid; place-items:center;
  padding:clamp(10px,3vw,28px);
  background:rgba(5,12,17,.96);
}
#training-overlay[hidden] { display:none; }
#training-overlay-content { width:min(760px,100%); max-height:100%; }
#training-active-panel {
  display:block;
  width:100%; max-height:calc(100dvh - 32px); overflow:auto;
  margin:0; padding:clamp(20px,5vw,42px);
  border:1px solid #49616d; border-radius:18px;
  background:#172630; box-shadow:0 20px 80px #0009;
}
#training-active-panel[hidden] { display:none; }
#training-progress {
  font-size:clamp(16px,2.5vw,20px); font-weight:750;
  letter-spacing:.04em; color:var(--accent);
}
#training-session-label { font-size:14px; }
#training-active-panel h3 {
  font-size:clamp(27px,5vw,38px)!important;
  line-height:1.15; margin:clamp(22px,5vh,42px) 0 18px!important;
}
#training-phase-instruction {
  font-size:clamp(21px,4vw,29px)!important;
  line-height:1.4!important; font-weight:550;
  margin:0 0 24px;
}
#training-phase-started {
  font-size:clamp(15px,2.8vw,19px);
  line-height:1.4; font-weight:700; color:var(--blue);
}
#training-countdown {
  min-height:1.25em; text-align:center;
  font-size:clamp(64px,15vw,112px)!important;
  line-height:1.1; font-weight:800!important;
  letter-spacing:-.04em; color:var(--accent);
  margin:22px 0!important;
}
#training-active-panel .control-grid {
  display:grid; grid-template-columns:1fr; gap:12px; margin-top:24px;
}
#training-next-button {
  min-height:72px; padding:18px;
  font-size:clamp(19px,3.5vw,24px); font-weight:800;
  border-radius:13px;
}
#training-abort-button {
  min-height:48px; font-size:15px;
  background:transparent; border-color:#53616a;
}
#training-active-panel .control-message {
  font-size:16px; line-height:1.45; margin-top:18px;
}
body.training-open { overflow:hidden; }
@media(max-width:600px) {
  #training-overlay { padding:0; }
  #training-overlay-content { height:100%; max-height:100%; }
  #training-active-panel {
    min-height:100%; max-height:100%; border:0;
    border-radius:0; padding:calc(22px + env(safe-area-inset-top)) 22px
      calc(22px + env(safe-area-inset-bottom));
    display:flex; flex-direction:column; justify-content:center;
  }
  #training-active-panel .control-grid { margin-top:auto; padding-top:24px; }
}


#training-phase-visual {
  width:min(100%,340px); height:clamp(132px,24vh,190px);
  margin:8px auto 18px; display:grid; place-items:center;
  border:1px solid #3b5663; border-radius:14px;
  background:linear-gradient(145deg,#203642,#14232c);
  overflow:hidden;
}
#training-phase-visual svg { width:100%; height:100%; max-height:180px; }
#training-phase-visual .visual-caption { fill:#d9e8eb; font:700 13px system-ui,sans-serif; }
#training-phase-visual .visual-line { fill:none; stroke:#b8cbd1; stroke-width:4; stroke-linecap:round; stroke-linejoin:round; }
#training-phase-visual .visual-active { fill:#65d6bd; stroke:#65d6bd; }
@media(max-width:600px) {
  #training-phase-visual { width:min(100%,300px); height:clamp(125px,20vh,165px); margin:0 auto 16px; }
}


/* Refined application-wide visual system */
:root {
  --bg:#0c141b;
  --panel:#131f29;
  --panel2:#1b2a35;
  --line:#2a3d49;
  --text:#eef4f6;
  --muted:#9aabb5;
  --accent:#70ddc3;
  --blue:#83c3ed;
  --orange:#e9bd78;
  --red:#ed8585;
}
body { font-size:14px; letter-spacing:.005em; }
.site-top { background:rgba(12,20,27,.94); backdrop-filter:blur(18px); }
header { background:transparent; border-bottom:1px solid var(--line); padding:15px 22px; }
.logo { width:36px; height:36px; border-radius:12px; background:#1c3c3b; }
main { max-width:1160px; padding-top:24px; }
h2 { font-size:clamp(21px,2.5vw,26px); font-weight:720; letter-spacing:-.035em; }
.intro { max-width:760px; font-size:13px; line-height:1.55; margin-bottom:18px; }
.section-title { margin:22px 0 10px; font-size:11px; letter-spacing:1.1px; }
.grid { gap:10px; }
.card {
  border:1px solid rgba(130,160,175,.10);
  border-radius:15px;
  background:linear-gradient(145deg,rgba(27,42,53,.96),rgba(17,30,39,.96));
  padding:15px;
  box-shadow:0 5px 18px rgba(0,0,0,.10);
}
.metric-value { letter-spacing:-.035em; }
.panel { border:1px solid rgba(130,160,175,.14); border-radius:15px; background:var(--panel); }
.panel-head { padding:13px 16px; }
.panel-body { padding:15px 16px; }
nav { gap:5px; padding:9px 16px; background:transparent; border:0; }
nav button { padding:9px 13px; border-radius:999px; font-size:12px; transition:background .15s,color .15s; }
nav button.active { background:#1d3d3a; border-color:#315e56; color:var(--accent); }
button,.action-button,.signal-activity-filter-button { transition:background .15s,border-color .15s,color .15s,transform .15s; }
button:active,.action-button:active { transform:translateY(1px); }
.action-button { border-radius:10px; }
.action-button.primary { background:#1c4843; border-color:#36776a; color:var(--accent); }
.notice { border-radius:12px; }
.placeholder { border-radius:13px; background:rgba(255,255,255,.015); }
.discovery-group {
  margin:12px 0;
  border:1px solid rgba(130,160,175,.14);
  border-radius:14px;
  background:rgba(19,31,41,.72);
  overflow:hidden;
}
.discovery-group > summary {
  display:flex; align-items:center; justify-content:space-between; gap:12px;
  padding:14px 16px; cursor:pointer; list-style:none;
  font-size:13px; font-weight:680;
}
.discovery-group > summary::-webkit-details-marker { display:none; }
.discovery-group > summary::after { content:"+"; color:var(--accent); font-size:19px; line-height:1; }
.discovery-group[open] > summary { border-bottom:1px solid var(--line); }
.discovery-group[open] > summary::after { content:"−"; }
.discovery-group > .discovery-details { margin:0; border:0; border-radius:0; background:transparent; border-bottom:1px solid rgba(130,160,175,.10); }
.discovery-group > .discovery-details:last-child { border-bottom:0; }
.discovery-group > .discovery-details > summary { padding:12px 16px 12px 25px; font-size:12px; font-weight:600; }
.discovery-group > .discovery-details > .panel { margin:0 12px 12px; border-radius:12px; }
.discovery-group > .discovery-details[open] > summary { border-bottom:0; color:var(--accent); }
table { border-collapse:separate!important; border-spacing:0; }
th { color:var(--muted); font-size:10px; letter-spacing:.06em; text-transform:uppercase; }
td,th { border-bottom-color:rgba(130,160,175,.12)!important; }
input,select,textarea { accent-color:var(--accent); }
:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
@media(max-width:700px) {
  header { padding:12px 14px; }
  nav { padding:8px 10px; }
  main { padding:17px 12px 36px; }
  .card { border-radius:13px; padding:12px; }
  .discovery-group > .discovery-details > .panel { margin:0 7px 8px; }
}
</style>
</head>
<body>
<div class="site-top">
<header>
  <div class="brand">
    <div class="logo">⌁</div>
    <div><h1>CAN Intelligence</h1><div class="subtitle">Transit CAN discovery system</div></div>
  </div>
  <div class="header-status"><span class="dot good"></span>LOCAL SYSTEM<br><span id="clock">Connecting…</span></div>
</header>
<nav>
  <button class="active" data-view="dashboard">Overview</button>
  <button data-view="signal-activity">Signal Activity</button>
  <button data-view="discoveries">Discoveries</button>
</nav>
</div>
<main>
  <section id="dashboard">
    <div class="eyebrow">SYSTEM OVERVIEW</div>
    <h2>CAN intelligence dashboard</h2>
    <p class="intro">Continuous passive CAN capture, raw activity measurements and findings you have personally confirmed.</p>
    <div class="grid">
      <div class="card"><div class="metric-label">USB adapter</div><div class="metric-value" id="adapter">Checking</div><div class="metric-note" id="adapter-note">CANable V2</div></div>
      <div class="card"><div class="metric-label">CAN interface</div><div class="metric-value" id="interface">Checking</div><div class="metric-note" id="interface-note">can0</div></div>
      <div class="card"><div class="metric-label">Recorded frames</div><div class="metric-value" id="frames">—</div><div class="metric-note">Permanent database</div></div>
      <div class="card"><div class="metric-label">Manual discoveries</div><div class="metric-value" id="manual-overview-discoveries">0</div><div class="metric-note">Named and categorised by you</div></div>
    </div>
    <div class="section-title">Recording status</div>
    <div class="panel">
      <div class="panel-head"><strong>System status</strong><span id="refresh-state" class="metric-note">Refreshing automatically</span></div>
      <div class="panel-body">
        <div class="status-row"><span>USB adapter</span><span id="usb-detail">—</span></div>
        <div class="status-row"><span>Linux interface</span><span id="can-detail">—</span></div>
        <div class="status-row"><span>Selected mode</span><span id="selected-mode">Checking</span></div>
        <div class="status-row"><span>Capture source</span><span id="selected-capture-source">Checking</span></div>
        <div class="status-row"><span>Capture engine</span><span>Implemented</span></div>
        <div class="status-row"><span>Database captures</span><span id="captures">—</span></div>
        <div class="status-row"><span>Known CAN IDs</span><span id="messages">—</span></div>
      </div>
    </div>
    <div class="notice">Passive monitoring only at this stage. No CAN frames are being transmitted and no vehicle settings are being changed.</div>
  </section>

  <section id="discoveries" hidden>
    <div class="eyebrow">USER-REGISTERED FINDINGS</div>
    <h2>Discoveries</h2>
    <p class="intro">Messages and fields you have personally identified and named from Signal Activity. Nothing is automatically interpreted or categorised.</p>
    <div class="panel" style="margin:14px 0">
      <div class="panel-head"><strong>Registered messages and fields</strong><span class="metric-note" id="manual-discovery-count">Loading…</span></div>
      <div class="panel-body" id="manual-discovery-list"><div class="metric-note">Loading manually registered discoveries…</div></div>
    </div>
  </section>

  <section id="signal-activity" hidden>
    <div class="panel" style="margin-bottom:14px">
      <div class="panel-body">
        <div class="eyebrow">MANUAL INVESTIGATION</div>
        <h2 style="margin:4px 0 10px">Raw CAN activity</h2>
        <p class="metric-note">Sessions mark a section of the continuous capture. They do not start or stop the receiver. Only bytes and individual bits that actually changed in the selected session can be registered as background noise.</p>
        <div class="signal-activity-toolbar">
          <button id="manual-session-start" class="signal-activity-filter-button" type="button">Start session</button>
          <button id="manual-session-end" class="signal-activity-filter-button" type="button" disabled>End session</button>
          <button id="manual-session-refresh" class="signal-activity-filter-button" type="button">Refresh activity</button>
          <select id="manual-session-select" aria-label="Activity session" style="min-width:190px"><option value="">Select a session</option></select>
          <span id="manual-session-status" class="metric-note">Loading sessions…</span>
        </div>
        <div id="manual-session-summary" class="metric-note" style="margin:10px 0">Choose or start a session to inspect raw CAN activity.</div>
        <div id="manual-activity-list" class="signal-activity-list"></div>
        <details style="margin-top:14px">
          <summary>Registered background-noise exclusions</summary>
          <div id="manual-noise-list" class="metric-note" style="margin-top:10px">Loading exclusions…</div>
        </details>
      </div>
    </div>
    </div>
  </section>

  
  <footer>CAN Intelligence · Local vehicle research system · <span id="updated">Waiting for first update</span></footer>
</main>

<script>
const $ = id => document.getElementById(id);
let selectedCaptureMode = "Unavailable";
let selectedCaptureInterface = "";
let selectedCaptureAvailable = false;
let captureIsRunning = false;
let validationCandidates = [];
let validationCursor = 0;
let validationRunID = 0;
let validationValues = new Map();
let validationSeenStates = new Map();
let validationActivity = new Map();
let validationObservedInWindow = new Map();
let hiddenSignalIdentities = new Set();
let showHiddenSignals = false;
let hiddenSignalRequestRunning = false;
let backgroundNoiseIdentities = new Map();
let showBackgroundNoise = false;
let backgroundNoiseRequestRunning = false;
let validationActivityWindowStarted = false;
let validationActivityWindowActive = false;
let validationActivityWindowStartFrameID = 0;
let validationActivityWindowEndFrameID = 0;
let validationActivityWindowRunID = 0;
let validationActivityWindowMarkedBackground = false;
let validationAttributions = new Map();
let validationPollInFlight = false;
let validationInitialised = false;



function setText(id, value) {
  const element = $(id);
  if (element) element.textContent = value;
}

async function refresh() {
  try {
    const response = await fetch('/api/status', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const s = await response.json();

    selectedCaptureMode = s.network_type === 'virtual' ? 'HOME' : s.network_type === 'physical' ? 'VAN' : 'Unavailable';
    selectedCaptureInterface = s.capture_interface || '';
    selectedCaptureAvailable = s.network_type === "physical"
      ? s.adapter_connected === true && s.interface_exists === true
      : s.capture_interface_exists === true && s.capture_interface_up === true;

    setText('selected-mode', selectedCaptureMode);
    setText('selected-capture-source', selectedCaptureInterface || 'Unavailable');

    setText('adapter', s.adapter_connected ? 'Detected' : 'Missing');
    setText('adapter-note', s.adapter_connected ? 'CANable V2 · gs_usb' : 'USB adapter not detected');
    setText('interface', s.interface_exists ? s.interface_state.toUpperCase() : 'Missing');
    setText('interface-note', s.interface_exists ? 'Linux interface can0' : 'can0 not present');
    setText('frames', s.database_frames.toLocaleString());
    setText('captures', s.database_captures.toLocaleString());
    setText('messages', s.database_messages.toLocaleString());
    setText('usb-detail', s.adapter_connected ? 'Detected · 1d50:606f' : 'Not detected');
    setText('can-detail', s.interface_exists ? s.interface_state : 'Not present');
    setText('updated', 'Updated ' + new Date(s.server_time).toLocaleTimeString());
    setText('refresh-state', 'Live · refreshes every 3 seconds');
  } catch (error) {
    setText('refresh-state', 'Connection lost');
    setText('clock', 'Offline');
  }
}

function setCANMessage(message, type = '') {
  const element = $('can-control-message');
  element.textContent = message;
  element.className = 'control-message' + (type ? ' ' + type : '');
}

async function refreshCAN() {
  try {
    const response = await fetch('/api/can/status', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);

    const s = await response.json();
    const adapterReady = s.adapter_connected && s.interface_exists;
    const running = s.interface_up === true;
    const protectedMode = s.listen_only === true;
    const bitrateMatch = (s.interface_details || "").match(/\bbitrate\s+(\d+)/);
    const configuredBitrate = bitrateMatch ? Number(bitrateMatch[1]) : 0;

    setText('can-mode-notice',
      s.mode === 'HOME'
        ? 'HOME mode is active. The virtual CAN receiver starts automatically when available.'
        : s.mode === 'VAN'
          ? 'VAN mode is active. HS-CAN is configured automatically at 125 kbit/s in verified listen-only mode. The system never transmits CAN messages.'
          : 'The selected network mode could not be verified; automatic listening is waiting.');

    setText('hardware-adapter', s.adapter_connected ? 'Connected' : 'Not detected');
    setText('hardware-interface', s.interface_exists ? 'can0 present' : 'Not present');
    setText('can-bitrate-status', protectedMode && configuredBitrate ? (configuredBitrate / 1000) + ' kbit/s' : 'Not configured');
    setText('can-mode-status', protectedMode ? 'Verified · listen-only' : 'Not verified');
    setText('can-running-status', running ? 'Running' : 'Waiting / stopped');

    if (s.mode !== 'VAN') {
      setCANMessage(s.mode === 'HOME'
        ? 'HOME mode: the virtual receiver is managed automatically.'
        : 'Network mode is unavailable. The receiver will retry automatically.', s.mode === 'HOME' ? 'success' : 'error');
    } else if (!adapterReady) {
      setCANMessage('CANable adapter or can0 is unavailable. Automatic detection will retry.', 'error');
    } else if (running && protectedMode && configuredBitrate === 125000) {
      setCANMessage('HS-CAN is running at 125 kbit/s with verified listen-only protection.', 'success');
    } else {
      setCANMessage('CANable detected. Automatic HS-CAN initialisation is in progress or awaiting the receiver.', 'error');
    }
  } catch (error) {
    setCANMessage('Unable to read CAN status: ' + error.message, 'error');
  }
}

/* Dashboard navigation */

document.querySelectorAll('nav button').forEach(button => {
  button.addEventListener('click', () => {
    document.querySelectorAll('nav button').forEach(item => item.classList.remove('active'));
    button.classList.add('active');

    document.querySelectorAll('main section').forEach(section => {
      section.hidden = true;
    });

    $(button.dataset.view).hidden = false;

    if (button.dataset.view === "discoveries") {
      refreshManualDiscoveries().catch(error=>setText('manual-discovery-count','Unavailable: '+error.message));
    }
    if (button.dataset.view === "signal-activity") {
      refreshManualSessions().then(()=>{if(manualSelectedSessionID)loadManualActivity();})
        .catch(error=>setText('manual-session-status','Could not load sessions: '+error.message));
      refreshManualNoise().catch(error=>setText('manual-noise-list','Could not load exclusions: '+error.message));
      refreshManualDiscoveries().catch(error=>setText('manual-session-status','Could not load discoveries: '+error.message));
    }
  });
});

let manualSelectedSessionID=0;
let manualSessionStatus='';
let manualActivityPayload=null;
let manualNoiseRecords=[];
let manualDiscoveries=[];
let manualFieldDiscoveries=[];
let manualActivityBusy=false;

function manualMessageIdentity(message) {
  return [Number(message.network_id),Number(message.can_id),message.extended?1:0].join(':');
}
function renderManualDiscoveries() {
  const list=$('manual-discovery-list');
  if(!list)return;
  list.replaceChildren();
  const totalManualDiscoveries=manualDiscoveries.length+manualFieldDiscoveries.length;
  $('manual-discovery-count').textContent=totalManualDiscoveries+' registered';
  setText('manual-overview-discoveries',totalManualDiscoveries.toLocaleString());
  if(!manualDiscoveries.length&&!manualFieldDiscoveries.length){list.textContent='No messages or fields have been named yet. Open a message in Signal Activity to register one.';return;}
  for(const item of manualDiscoveries){
    const row=document.createElement('div');
    row.style.cssText='display:flex;gap:12px;align-items:flex-start;justify-content:space-between;padding:10px 0;border-bottom:1px solid var(--line)';
    const detail=document.createElement('div');detail.style.minWidth='0';
    const heading=document.createElement('strong');heading.textContent=item.name+' · '+item.category;
    const meta=document.createElement('div');meta.className='metric-note';
    meta.textContent='0x'+Number(item.can_id).toString(16).toUpperCase()+' · '+(item.extended?'extended':'standard')+' · network '+item.network_id+' · session #'+item.source_session_id;
    detail.append(heading,meta);
    if(item.description){const description=document.createElement('div');description.className='metric-note';description.textContent=item.description;detail.appendChild(description);}
    const remove=document.createElement('button');remove.type='button';remove.className='signal-activity-filter-button';remove.textContent='Remove';
    remove.addEventListener('click',async()=>{
      try {await manualJSON('/api/discoveries/manual-messages',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:item.id})});await refreshManualDiscoveries();if(manualActivityPayload)renderManualActivity();}
      catch(error){setText('manual-discovery-count','Could not remove: '+error.message);}
    });
    row.append(detail,remove);list.appendChild(row);
  }
  for(const item of manualFieldDiscoveries){
    const row=document.createElement('div');
    row.style.cssText='display:flex;gap:12px;align-items:flex-start;justify-content:space-between;padding:10px 0;border-bottom:1px solid var(--line)';
    const detail=document.createElement('div');detail.style.minWidth='0';
    const field=item.bit_length===8?'Byte '+Math.floor(item.start_bit/8):'Bit '+item.start_bit;
    const heading=document.createElement('strong');heading.textContent=item.name+' · '+item.category;
    const meta=document.createElement('div');meta.className='metric-note';
    meta.textContent='0x'+Number(item.can_id).toString(16).toUpperCase()+' · '+field+' · '+(item.extended?'extended':'standard')+' · network '+item.network_id+' · session #'+item.source_session_id;
    detail.append(heading,meta);
    if(item.description){const note=document.createElement('div');note.className='metric-note';note.textContent=item.description;detail.appendChild(note);}
    const remove=document.createElement('button');remove.type='button';remove.className='signal-activity-filter-button';remove.textContent='Remove';
    remove.addEventListener('click',async()=>{
      try{await manualJSON('/api/discoveries/manual-fields',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:item.id})});await refreshManualDiscoveries();if(manualActivityPayload)renderManualActivity();}
      catch(error){setText('manual-discovery-count','Could not remove field: '+error.message);}
    });
    row.append(detail,remove);list.appendChild(row);
  }
}
async function refreshManualDiscoveries() {
  const [messages,fields]=await Promise.all([
    manualJSON('/api/discoveries/manual-messages'),
    manualJSON('/api/discoveries/manual-fields')
  ]);
  manualDiscoveries=messages.discoveries||[];
  manualFieldDiscoveries=fields.discoveries||[];
  renderManualDiscoveries();
}
function manualFieldIdentity(message,startBit,bitLength) {
  return [Number(message.network_id),Number(message.can_id),message.extended?1:0,
    Number(startBit),Number(bitLength),'little_endian'].join(':');
}
function addFieldDiscoveryEditor(container,message,startBit,bitLength) {
  const existing=manualFieldDiscoveries.find(item=>manualFieldIdentity(item,item.start_bit,item.bit_length)===
    manualFieldIdentity(message,startBit,bitLength));
  const wrap=document.createElement('div');wrap.style.cssText='margin-top:7px';
  const open=document.createElement('button');open.type='button';open.className='signal-activity-filter-button';
  open.textContent=existing?'Edit field discovery':'Name this '+(bitLength===8?'byte':'bit');
  const editor=document.createElement('div');editor.hidden=true;editor.style.cssText='padding:8px 0';
  const name=document.createElement('input');name.type='text';name.maxLength=120;name.placeholder='Field name';name.value=existing?.name||'';
  name.style.cssText='display:block;width:100%;margin:5px 0;padding:8px;border:1px solid var(--line);border-radius:7px;background:var(--panel2);color:var(--text);font:inherit';
  const category=document.createElement('input');category.type='text';category.maxLength=80;category.placeholder='Category';category.value=existing?.category||'';category.style.cssText=name.style.cssText;
  const description=document.createElement('textarea');description.rows=2;description.maxLength=500;description.placeholder='Optional notes';description.value=existing?.description||'';description.style.cssText=name.style.cssText+';resize:vertical';
  const save=document.createElement('button');save.type='button';save.className='signal-activity-filter-button';save.textContent='Save field discovery';
  save.addEventListener('click',async()=>{
    save.disabled=true;
    try{
      await manualJSON('/api/discoveries/manual-fields',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({session_id:manualSelectedSessionID,network_id:message.network_id,can_id:message.can_id,
          extended:message.extended,start_bit:startBit,bit_length:bitLength,byte_order:'little_endian',
          name:name.value,category:category.value,description:description.value})});
      await refreshManualDiscoveries();renderManualActivity();
      setText('manual-session-status','Registered '+(bitLength===8?'byte '+Math.floor(startBit/8):'bit '+startBit)+' as '+name.value.trim()+'.');
    }catch(error){setText('manual-session-status','Could not register field: '+error.message);save.disabled=false;}
  });
  open.addEventListener('click',()=>{editor.hidden=!editor.hidden;});
  editor.append(name,category,description,save);wrap.append(open,editor);container.appendChild(wrap);
}

function manualNoiseIdentity(item) {
  return [Number(item.network_id),Number(item.can_id),item.extended?1:0,
    Number(item.start_bit),Number(item.bit_length),String(item.byte_order)].join(':');
}
async function manualJSON(url, options={}) {
  const response=await fetch(url,{cache:'no-store',...options});
  const data=await response.json();
  if(!response.ok) throw new Error(data.error||'Request failed');
  return data;
}
async function refreshManualNoise() {
  const data=await manualJSON('/api/activity-sessions/background-noise');
  manualNoiseRecords=data.background_noise||[];
  const list=$('manual-noise-list');
  if(!list) return;
  list.replaceChildren();
  if(!manualNoiseRecords.length){list.textContent='No manual background-noise exclusions registered.';return;}
  for(const item of manualNoiseRecords){
    const row=document.createElement('div');
    row.style.cssText='display:flex;gap:10px;align-items:center;justify-content:space-between;padding:6px 0;border-bottom:1px solid var(--line)';
    const label=document.createElement('span');
    label.textContent='0x'+Number(item.can_id).toString(16).toUpperCase()+
      ' · '+(item.bit_length===8?'byte '+Math.floor(item.start_bit/8):'bit '+item.start_bit)+
      ' · '+(item.extended?'extended':'standard');
    const remove=document.createElement('button');
    remove.type='button';remove.className='signal-activity-filter-button';remove.textContent='Restore';
    remove.addEventListener('click',async()=>{
      try {
        await manualJSON('/api/activity-sessions/background-noise',{method:'DELETE',
          headers:{'Content-Type':'application/json'},body:JSON.stringify({id:item.id})});
        await refreshManualNoise();renderManualActivity();
      } catch(error) { setText('manual-session-status','Could not restore exclusion: '+error.message); }
    });
    row.append(label,remove);list.appendChild(row);
  }
}
async function refreshManualSessions(selectID=manualSelectedSessionID) {
  const data=await manualJSON('/api/activity-sessions');
  const select=$('manual-session-select');
  const active=(data.sessions||[]).find(item=>item.status==='active');
  select.replaceChildren();
  const placeholder=document.createElement('option');placeholder.value='';placeholder.textContent='Select a session';select.appendChild(placeholder);
  for(const session of data.sessions||[]){
    const option=document.createElement('option');option.value=String(session.id);
    option.textContent='#'+session.id+' · '+session.status+' · '+new Date(session.started_at).toLocaleString();
    select.appendChild(option);
  }
  if(selectID && (data.sessions||[]).some(item=>Number(item.id)===Number(selectID))) {
    select.value=String(selectID);manualSelectedSessionID=Number(selectID);
  } else if(active) {
    select.value=String(active.id);manualSelectedSessionID=Number(active.id);
  } else {
    manualSelectedSessionID=Number(select.value||0);
  }
  manualSessionStatus=active?'active':'';
  $('manual-session-end').disabled=!active;
  $('manual-session-start').disabled=!!active;
  setText('manual-session-status',active?'Session #'+active.id+' is recording activity; receiver remains running.':'No session currently active.');
}
function renderManualActivity() {
  const list=$('manual-activity-list');
  if(!list)return;
  list.replaceChildren();
  const payload=manualActivityPayload;
  if(!payload){list.textContent='Select a session and refresh its activity.';return;}
  const activeNoise=new Set(manualNoiseRecords.map(manualNoiseIdentity));
  const messages=payload.messages||[];
  setText('manual-session-summary',(payload.frame_count||0).toLocaleString()+' frames · '+
    messages.length.toLocaleString()+' CAN messages · '+(payload.measurement_only?'raw measurements only':''));
  if(!messages.length){list.textContent='No valid CAN data frames were captured in this session.';return;}
  for(const message of messages){
    const visibleBytes=message.bytes.filter(byte=>{
      const byteKey=[message.network_id,message.can_id,message.extended?1:0,byte.start_bit,8,'little_endian'].join(':');
      if(activeNoise.has(byteKey))return false;
      return byte.bits.some(bit=>!activeNoise.has([message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':')));
    });
    if(!visibleBytes.length)continue;
    const card=document.createElement('details');card.open=false;
    card.style.cssText='border:1px solid var(--line);border-radius:10px;padding:10px;margin:8px 0';
    const summary=document.createElement('summary');
    summary.style.cssText='cursor:pointer;font-weight:700;padding:5px';
    summary.textContent=message.can_id_hex+(message.extended?' · extended':' · standard')+
      ' · '+message.frames+' frames · '+visibleBytes.length+' visible bytes';
    card.appendChild(summary);
    const existing=manualDiscoveries.find(item=>manualMessageIdentity(item)===manualMessageIdentity(message));
    const editor=document.createElement('div');editor.style.cssText='padding:12px 4px;border-top:1px solid var(--line);margin-top:8px';
    const editorTitle=document.createElement('strong');editorTitle.textContent='Name and categorise this CAN message';
    const nameInput=document.createElement('input');nameInput.type='text';nameInput.maxLength=120;nameInput.placeholder='Message name';nameInput.value=existing?.name||'';
    nameInput.style.cssText='display:block;width:100%;margin-top:8px;padding:9px;border:1px solid var(--line);border-radius:8px;background:var(--panel2);color:var(--text);font:inherit';
    const categoryInput=document.createElement('input');categoryInput.type='text';categoryInput.maxLength=80;categoryInput.placeholder='Category (e.g. Body, Engine, Lighting)';categoryInput.value=existing?.category||'';
    categoryInput.style.cssText=nameInput.style.cssText;
    const descriptionInput=document.createElement('textarea');descriptionInput.maxLength=500;descriptionInput.rows=2;descriptionInput.placeholder='Optional notes about this message';descriptionInput.value=existing?.description||'';
    descriptionInput.style.cssText=nameInput.style.cssText+';resize:vertical';
    const save=document.createElement('button');save.type='button';save.className='signal-activity-filter-button';save.style.marginTop='8px';save.textContent=existing?'Update discovery':'Save discovery';
    save.addEventListener('click',async()=>{
      save.disabled=true;
      try {
        await manualJSON('/api/discoveries/manual-messages',{method:'POST',headers:{'Content-Type':'application/json'},
          body:JSON.stringify({session_id:manualSelectedSessionID,network_id:message.network_id,can_id:message.can_id,
            extended:message.extended,name:nameInput.value,category:categoryInput.value,description:descriptionInput.value})});
        await refreshManualDiscoveries();
        setText('manual-session-status','Saved '+nameInput.value.trim()+' in '+categoryInput.value.trim()+'.');
        save.textContent='Update discovery';
      } catch(error){setText('manual-session-status','Could not save discovery: '+error.message);save.disabled=false;}
    });
    editor.append(editorTitle,nameInput,categoryInput,descriptionInput,save);card.appendChild(editor);
    for(const byte of visibleBytes){
      const byteKey=[message.network_id,message.can_id,message.extended?1:0,byte.start_bit,8,'little_endian'].join(':');
      const excludedBits=byte.bits.filter(bit=>activeNoise.has([message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':'))).length;
      const visibleBits=byte.bits.filter(bit=>!activeNoise.has([message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':')));
      const byteRow=document.createElement('div');
      byteRow.style.cssText='padding:10px 4px;border-top:1px solid var(--line);margin-top:8px';
      const byteHead=document.createElement('div');
      byteHead.style.cssText='display:flex;gap:8px;align-items:center;justify-content:space-between;flex-wrap:wrap';
      const byteLabel=document.createElement('strong');
      byteLabel.textContent=excludedBits?'Byte '+byte.index+' · aggregate hidden ('+excludedBits+' excluded bits)':'Byte '+byte.index+' · '+byte.samples+' samples · '+byte.changes+' changes · '+byte.unique_values+' distinct values';
      byteHead.appendChild(byteLabel);
      if(!excludedBits && byte.changes>0){
        addFieldDiscoveryEditor(byteRow,message,byte.start_bit,8);
        const markByte=document.createElement('button');markByte.type='button';markByte.className='signal-activity-filter-button';
        markByte.textContent=activeNoise.has(byteKey)?'Already background':'Mark active byte as background';
        markByte.disabled=activeNoise.has(byteKey);
        markByte.addEventListener('click',()=>markManualNoise(message,byte.start_bit,8,markByte));
        byteHead.appendChild(markByte);
      } else {
        const inactive=document.createElement('span');inactive.className='metric-note';inactive.textContent='No byte activity';byteHead.appendChild(inactive);
      }
      byteRow.appendChild(byteHead);
      const bitGrid=document.createElement('div');
      bitGrid.style.cssText='display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:6px;margin-top:8px';
      for(const bit of visibleBits){
        const bitKey=[message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':');
        const bitCell=document.createElement('div');
        bitCell.style.cssText='border:1px solid var(--line);border-radius:7px;padding:6px;min-width:0';
        const bitLabel=document.createElement('div');bitLabel.style.fontWeight='600';
        bitLabel.textContent='Bit '+bit.start_bit;
        const bitStats=document.createElement('div');bitStats.className='metric-note';
        bitStats.textContent='0: '+bit.zero_count+' · 1: '+bit.one_count+' · changes: '+bit.transitions;
        bitCell.append(bitLabel,bitStats);
        if(bit.transitions>0){addFieldDiscoveryEditor(bitCell,message,bit.start_bit,1);}
          const markBit=document.createElement('button');markBit.type='button';markBit.className='signal-activity-filter-button';
          markBit.style.cssText='margin-top:5px;width:100%;font-size:11px;padding:5px';
          markBit.textContent=activeNoise.has(bitKey)?'Background':'Mark active bit';
          markBit.disabled=activeNoise.has(bitKey);
          markBit.addEventListener('click',()=>markManualNoise(message,bit.start_bit,1,markBit));
          bitCell.appendChild(markBit);
        } else {
          const quiet=document.createElement('div');quiet.className='metric-note';quiet.textContent='No bit activity';bitCell.appendChild(quiet);
        }
        bitGrid.appendChild(bitCell);
      }
      byteRow.appendChild(bitGrid);card.appendChild(byteRow);
    }
    list.appendChild(card);
  }
  if(!list.children.length)list.textContent='All observed bytes and bits in this session are currently excluded as background noise.';
}
async function loadManualActivity() {
  if(!manualSelectedSessionID || manualActivityBusy)return;
  manualActivityBusy=true;
  try {
    manualActivityPayload=await manualJSON('/api/activity-sessions/activity?session_id='+manualSelectedSessionID);
    await refreshManualNoise();
    await refreshManualDiscoveries();
    renderManualActivity();
    setText('manual-session-status','Showing session #'+manualSelectedSessionID+' · '+manualActivityPayload.session.status);
  } catch(error) {
    setText('manual-session-status','Could not load raw activity: '+error.message);
  } finally {manualActivityBusy=false;}
}
async function markManualNoise(message,startBit,bitLength,button) {
  if(!manualSelectedSessionID || button.disabled)return;
  button.disabled=true;
  try {
    const data=await manualJSON('/api/activity-sessions/background-noise',{method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({session_id:manualSelectedSessionID,network_id:message.network_id,
        can_id:message.can_id,extended:message.extended,start_bit:startBit,
        bit_length:bitLength,byte_order:'little_endian'})});
    await refreshManualNoise();
    renderManualActivity();
    setText('manual-session-status',(data.added?'Registered':'Already registered')+
      ' '+(bitLength===8?'byte '+Math.floor(startBit/8):'bit '+startBit)+
      ' from '+message.can_id_hex+' ('+data.changes+' observed changes).');
  } catch(error) {
    button.disabled=false;
    setText('manual-session-status','Selection not registered: '+error.message);
  }
}
$('manual-session-start').addEventListener('click',async()=>{
  try {
    const data=await manualJSON('/api/activity-sessions/start',{method:'POST'});
    manualSelectedSessionID=Number(data.session.id);
    await refreshManualSessions(manualSelectedSessionID);
    await loadManualActivity();
  } catch(error) {setText('manual-session-status','Could not start session: '+error.message);}
});
$('manual-session-end').addEventListener('click',async()=>{
  try {
    await manualJSON('/api/activity-sessions/end',{method:'POST'});
    await refreshManualSessions(manualSelectedSessionID);
    await loadManualActivity();
  } catch(error) {setText('manual-session-status','Could not end session: '+error.message);}
});
$('manual-session-refresh').addEventListener('click',loadManualActivity);
$('manual-session-select').addEventListener('change',async event=>{
  manualSelectedSessionID=Number(event.target.value||0);
  manualActivityPayload=null;
  await loadManualActivity();
});

refresh();
refreshManualSessions().then(()=>{if(manualSelectedSessionID)loadManualActivity();})
  .catch(error=>setText('manual-session-status','Could not load sessions: '+error.message));
refreshManualNoise().catch(error=>setText('manual-noise-list','Could not load exclusions: '+error.message));
refreshManualDiscoveries().catch(error=>setText('manual-discovery-count','Unavailable: '+error.message));
setInterval(refresh,3000);
// Legacy candidate validation is intentionally not started in the manual workflow.
</script>
</body>
</html>`
