package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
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
	if err := recoverInterruptedTrainingSessions(db); err != nil {
		log.Fatalf("Cannot recover interrupted guided training sessions: %v", err)
	}

	readerURL := url.URL{Scheme: "file", Path: dbPath}
	readerDSN := readerURL.String() + "?mode=ro&_busy_timeout=5000&_query_only=1"
	readerDB, err := sql.Open("sqlite3", readerDSN)
	if err != nil {
		log.Fatalf("Cannot open read-only analysis database: %v", err)
	}
	defer readerDB.Close()
	readerDB.SetMaxOpenConns(1)
	if err := readerDB.Ping(); err != nil {
		log.Fatalf("Cannot access read-only analysis database: %v", err)
	}

	captureManager := NewCaptureManager(db)
	analysisManager := NewSignalAnalysisManager(db, readerDB)
	trainingManager := NewTrainingManager(db, captureManager)
	app := &App{db: db, capture: captureManager, analysis: analysisManager, training: trainingManager}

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
	mux.HandleFunc("/api/database/summary", app.handleDatabaseSummary)
	mux.HandleFunc("/api/database/captures", app.handleDatabaseCaptures)
	mux.HandleFunc("/api/database/frames", app.handleDatabaseFrames)
	mux.HandleFunc("/api/discoveries/messages", app.handleDiscoveredMessages)
	mux.HandleFunc("/api/analysis/start", app.handleAnalysisStart)
	mux.HandleFunc("/api/analysis/status", app.handleAnalysisStatus)
	mux.HandleFunc("/api/discoveries/candidates", app.handleSignalCandidates)
	mux.HandleFunc("/api/analysis/signal-context", app.handleSignalContext)
	mux.HandleFunc("/api/validation/live", app.handleValidationLive)
	mux.HandleFunc("/api/validation/lock", app.handleValidationLock)
	mux.HandleFunc("/api/validation/unlock", app.handleValidationUnlock)
	mux.HandleFunc("/api/signal-activity/hidden", app.handleSignalActivityHidden)
	mux.HandleFunc("/api/signal-activity/background-noise", app.handleSignalActivityBackgroundNoise)
	mux.HandleFunc("/api/analysis/baseline", app.handleBaselineAnalysis)
	mux.HandleFunc("/api/training/protocol", app.handleTrainingProtocol)
	mux.HandleFunc("/api/training/status", app.handleTrainingStatus)
	mux.HandleFunc("/api/training/start", app.handleTrainingStart)
	mux.HandleFunc("/api/training/advance", app.handleTrainingAdvance)
	mux.HandleFunc("/api/training/finish", app.handleTrainingFinish)
	mux.HandleFunc("/api/training/baseline/recover", app.handleTrainingBaselineRecovery)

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
  <button data-view="monitor">Live monitor</button>
  <button data-view="signal-activity">Signal activity</button>
  <button data-view="database">Database</button>
  <button data-view="discoveries">Discoveries</button>
  <button data-view="training">Guided training</button>
  <button data-view="hardware">Hardware</button>
</nav>
</div>
<main>
  <section id="dashboard">
    <div class="eyebrow">SYSTEM OVERVIEW</div>
    <h2>CAN intelligence dashboard</h2>
    <p class="intro">A continuously developing record of the Transit’s CAN networks, messages, signals and behaviour.</p>
    <div class="grid">
      <div class="card"><div class="metric-label">USB adapter</div><div class="metric-value" id="adapter">Checking</div><div class="metric-note" id="adapter-note">CANable V2</div></div>
      <div class="card"><div class="metric-label">CAN interface</div><div class="metric-value" id="interface">Checking</div><div class="metric-note" id="interface-note">can0</div></div>
      <div class="card"><div class="metric-label">Recorded frames</div><div class="metric-value" id="frames">—</div><div class="metric-note">Permanent database</div></div>
      <div class="card"><div class="metric-label">Discovered signals</div><div class="metric-value" id="signals">—</div><div class="metric-note">Identified candidates</div></div>
    </div>
    <div class="section-title">Hardware and recording</div>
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

  <section id="monitor" hidden>
    <div class="eyebrow">OBSERVATION</div>
    <h2>Live CAN monitor</h2>
    <p class="intro">Start one complete recording session from the source selected by the HOME/VAN switch.</p>

    <div class="notice">
      <strong id="monitor-mode-title">Checking selected capture mode</strong><br>
      The selected capture source is determined by the physical HOME/VAN switch.
      Starting a session prepares CAN automatically in verified listen-only mode.
      No CAN messages are transmitted by the capture application.
    </div>

    <div class="grid" style="margin-top:15px">
      <div class="card">
        <div class="metric-label">Capture status</div>
        <div class="metric-value" id="capture-state">Stopped</div>
        <div class="metric-note" id="capture-interface">Interface: None</div>
      </div>
      <div class="card">
        <div class="metric-label">Frames received</div>
        <div class="metric-value" id="capture-received">0</div>
        <div class="metric-note" id="capture-source-note">Selected capture interface</div>
      </div>
      <div class="card">
        <div class="metric-label">Frames saved</div>
        <div class="metric-value" id="capture-saved">0</div>
        <div class="metric-note">Written to SQLite</div>
      </div>
      <div class="card">
        <div class="metric-label">Last frame</div>
        <div class="metric-value" id="capture-last" style="font-size:15px">—</div>
        <div class="metric-note" id="capture-started">Not started</div>
      </div>
    </div>

    <div class="panel">
      <div class="panel-head">
        <strong id="capture-controls-title">Continuous receiver</strong>
        <span class="metric-note" id="capture-controls-source">Automatic</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">CAN listening and recording start automatically whenever the selected network is available. This display can be paused without interrupting the receiver.</p>
        <div class="control-grid">
          <button type="button" class="action-button"
            id="capture-pause-button"
            onclick="toggleCapturePause()">
            Pause display
          </button>
        </div>
        <div id="capture-control-message" class="control-message"
          role="status" aria-live="polite">
          Waiting for the automatic receiver.
        </div>
      </div>
    </div>

    <div class="section-title">Frame stream</div>
    <div class="panel">
      <div class="panel-head">
        <strong>Recent CAN frames</strong>
        <span class="metric-note" id="capture-frame-count">0 displayed</span>
      </div>
      <div class="panel-body">
        <label for="capture-filter" class="metric-label">Filter by CAN ID</label>
        <input id="capture-filter" type="text"
          placeholder="e.g. 123 or 18FF50E5"
          autocomplete="off"
          style="width:100%;box-sizing:border-box;margin-top:7px;padding:11px;background:var(--panel2);color:var(--text);border:1px solid var(--line);border-radius:8px;font:inherit"
          oninput="refreshCaptureFrames()">

        <div style="overflow-x:auto;margin-top:15px">
          <table style="width:100%;border-collapse:collapse;text-align:left;font-size:12px">
            <thead>
              <tr>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Time</th>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Interface</th>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">CAN ID</th>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Format</th>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">DLC</th>
                <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Data</th>
              </tr>
            </thead>
            <tbody id="capture-frame-rows">
              <tr>
                <td colspan="6" style="padding:18px 8px;color:var(--muted)">
                  No captured frames yet.
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div class="metric-note" style="margin-top:12px">
          The table shows the latest 50 stored frames. Newest frames appear first.
        </div>
      </div>
    </div>
  </section>

  <section id="database" hidden>
    <div class="eyebrow">PERSISTENT RECORD</div>
    <h2>Message database</h2>
    <p class="intro">The permanent record of captured CAN traffic and the networks and messages discovered from it. Raw frames are retained independently of changing interpretations.</p>

    <div class="grid">
      <div class="card">
        <div class="metric-label">Raw frames</div>
        <div class="metric-value" id="db-frames">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Capture sessions</div>
        <div class="metric-value" id="db-captures">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Networks</div>
        <div class="metric-value" id="db-networks">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Discovered messages</div>
        <div class="metric-value" id="db-messages">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Signals</div>
        <div class="metric-value" id="db-signals">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Observations</div>
        <div class="metric-value" id="db-observations">0</div>
      </div>
    </div>

    <div class="section-title">Capture history</div>
    <div class="panel">
      <div class="panel-head">
        <strong>Recorded capture sessions</strong>
        <span class="metric-note" id="db-capture-count">Loading…</span>
      </div>
      <div class="panel-body" style="overflow-x:auto">
        <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap">
          <thead>
            <tr>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Started</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Interface / network</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Mode</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Bitrate</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Frames</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Ended</th>
            </tr>
          </thead>
          <tbody id="db-capture-rows">
            <tr><td colspan="6" style="padding:18px 8px;color:var(--muted)">Loading capture history…</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="section-title">Stored raw frames</div>
    <div class="panel">
      <div class="panel-head">
        <strong>Most recently recorded frames</strong>
        <span class="metric-note" id="db-frame-count">Loading…</span>
      </div>
      <div class="panel-body" style="overflow-x:auto">
        <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap">
          <thead>
            <tr>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Timestamp</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Interface</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Capture</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">CAN ID</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Format</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">DLC</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Data / status</th>
            </tr>
          </thead>
          <tbody id="db-frame-rows">
            <tr><td colspan="7" style="padding:18px 8px;color:var(--muted)">Loading stored frames…</td></tr>
          </tbody>
        </table>
      </div>
      <div class="panel-body">
        <div class="metric-note">Showing the latest 50 stored frames. This is a view of the permanent raw record, not a live capture display.</div>
      </div>
    </div>
  </section>

  <section id="discoveries" hidden>
    <div class="eyebrow">LEARNING SYSTEM</div>
    <h2>Discoveries and interpretations</h2>
    <p class="intro">Review the strongest vehicle-function hypotheses, then open the evidence when you need detail.</p>

    <div class="panel" style="margin:14px 0">
      <div class="panel-head"><strong>Manually named CAN messages</strong><span class="metric-note" id="manual-discovery-count">Loading…</span></div>
      <div class="panel-body" id="manual-discovery-list"><div class="metric-note">Loading manually registered discoveries…</div></div>
    </div>


    <div class="grid">
      <div class="card">
        <div class="metric-label">Discovered messages</div>
        <div class="metric-value" id="discovery-message-count">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Associated signals</div>
        <div class="metric-value" id="discovery-signal-count">0</div>
      </div>
    </div>

    

    <h3 class="section-title">Vehicle function overview</h3>
    <div id="vehicle-function-cards" class="grid function-grid">
      <div class="placeholder" style="grid-column:1/-1">Loading function evidence…</div>
    </div>
    <div id="vehicle-function-evidence" class="panel" hidden style="margin-top:14px">
      <div class="panel-head"><strong id="vehicle-function-evidence-title">Signal evidence</strong><button type="button" class="action-button" id="vehicle-function-evidence-close">Close</button></div>
      <div class="panel-body" id="vehicle-function-evidence-body"></div>
    </div>

    <details class="discovery-group"><summary>Behaviour overview</summary>
<details class="discovery-details" open><summary>Unified vehicle behaviour hypotheses</summary>
      <div class="panel">
        <div class="panel-head">
          <strong>Evidence-fused behavioural roles</strong>
          <span class="metric-note" id="vehicle-behaviour-count">Awaiting analysis</span>
        </div>
        <div class="panel-body">
          <p class="metric-note">These hypotheses combine baseline specificity, repeatable state changes, pulse and periodic behaviour, multi-state encodings and cross-signal timing. Strong means strong association with a controlled action, not proof of a direct switch input or causal source.</p>
          <div style="overflow-x:auto">
            <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px">
              <thead><tr>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Signal</th>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Hypothesis</th>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Evidence tier</th>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Controlled exercises</th>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Evidence flags</th>
                <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Reasoning</th>
              </tr></thead>
              <tbody id="vehicle-behaviour-rows">
                <tr><td colspan="6" style="padding:18px 8px;color:var(--muted)">Run signal analysis to build combined behaviour hypotheses.</td></tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    
</details>

<details class="discovery-group"><summary>Signal evidence</summary>
<details class="discovery-details"><summary>Historical signal analysis</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Analyse stored CAN frames</strong>
        <span class="metric-note" id="analysis-status-label">Not yet run</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">Analysis works through the stored history one message at a time. It uses a fixed frame snapshot, leaves live capture running, and resumes an interrupted run after an application restart. Analysis examines every payload bit independently, alongside byte and adjacent 16-bit fields. Behaviour classifications are evidence-based and do not automatically identify physical functions.</p>
        <div class="status-row">
          <span id="analysis-progress-text">No analysis has been run.</span>
          <span id="analysis-candidate-count">0 candidates</span>
        </div>
        <progress id="analysis-progress" value="0" max="100" style="width:100%;height:12px"></progress>
        <div class="control-grid" style="margin-top:12px">
          <button type="button" class="action-button primary" id="analysis-start-button" onclick="startSignalAnalysis()">Analyse stored frames</button>
        </div>
        <div id="analysis-control-message" class="control-message" role="status" aria-live="polite">Analysis has not started.</div>
      </div>
    </div>

    </details>

<details class="discovery-details"><summary>Signal candidates</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Fields showing variation</strong>
        <span class="metric-note" id="analysis-result-count">No candidates yet</span>
      </div>
      <div class="panel-body" style="overflow-x:auto">
        <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap">
          <thead>
            <tr>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Network</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">CAN ID</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Byte offset / field</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Samples</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Unique values</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Observed range</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Change rate</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Evidence score</th>
            </tr>
          </thead>
          <tbody id="analysis-candidate-rows">
            <tr><td colspan="8" style="padding:18px 8px;color:var(--muted)">Run analysis to identify changing fields.</td></tr>
          </tbody>
        </table>
      </div>
      <div class="panel-body">
        <div class="metric-note">Evidence score measures sample quantity, observed variation and value diversity. It is not confidence in a signal's meaning.</div>
      </div>
    </div>

    </details>

<details class="discovery-details"><summary>Baseline-informed signal context</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Signal behaviour by ignition state and test phase</strong>
        <span class="metric-note" id="signal-context-count">Awaiting analysis</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">Each candidate is measured separately in the saved ignition baseline and in compatible completed test phases. New values are differences from the matching baseline state, not proof of a control signal. Supporting sessions count independent completed training sessions.</p>
        <div style="overflow-x:auto">
          <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px">
            <thead><tr>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">CAN ID</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Field</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Observation</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Ignition state</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Phase</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Samples</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Change rate</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Baseline values</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Test values</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">New / shared</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Supporting sessions</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Periodic behaviour</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Estimated cycle</th>
            </tr></thead>
            <tbody id="signal-context-rows">
              <tr><td colspan="13" style="padding:18px 8px;color:var(--muted)">Run signal analysis to build baseline context.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>

    </details>

<details class="discovery-details"><summary>Interpreted signal states</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Repeatable numeric state transitions found during controlled exercises</strong>
        <span class="metric-note" id="signal-state-interpretation-count">Awaiting analysis</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">A mapping is promoted only when both action/return repetitions show stable states and the same numeric transition is reproduced in at least two independent sessions. Values are associated with the guided exercise, not assigned an assumed physical meaning.</p>
        <div style="overflow-x:auto">
          <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px">
            <thead><tr>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Signal</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Controlled exercise</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Assessment</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Baseline state</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Action-associated state</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Independent sessions</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Interpretation</th>
            </tr></thead>
            <tbody id="signal-state-interpretation-rows">
              <tr><td colspan="7" style="padding:18px 8px;color:var(--muted)">Run signal analysis to interpret repeated state transitions.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
</details>


</details>

<details class="discovery-group"><summary>Relationships and attribution</summary>
<details class="discovery-details"><summary>Event attribution and specificity</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>How selectively each signal responds to controlled events</strong>
        <span class="metric-note" id="signal-attribution-count">Awaiting analysis</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">A signal is only called event-specific when it repeats in at least two independent sessions, remains stable in the ignition baseline, and remains stable in at least two other controlled protocols with repeated observations. Other classifications deliberately remain cautious.</p>
        <div style="overflow-x:auto">
          <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px">
            <thead><tr>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Signal</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Assessment</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Controlled protocols</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Baseline activity</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Relationship/group context</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Reason</th>
            </tr></thead>
            <tbody id="signal-event-attribution-rows">
              <tr><td colspan="6" style="padding:18px 8px;color:var(--muted)">Run signal analysis to assess event specificity.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
</details>

<details class="discovery-details"><summary>Discovered signal groups</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Signals repeatedly involved in the same controlled event</strong>
        <span class="metric-note" id="signal-group-count">Awaiting analysis</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">Groups require at least three signals connected by repeatable relationships, with every link supported by at least two of the same independent sessions in the same test phase. These are event-related clusters, not confirmed vehicle functions.</p>
        <div id="signal-group-list">
          <p class="metric-note">Run signal analysis to discover event-related signal groups.</p>
        </div>
      </div>
    </div>
</details>

<details class="discovery-details"><summary>Cross-signal relationships</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Signals that change together or in sequence</strong>
        <span class="metric-note" id="signal-relationship-count">Awaiting analysis</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">Relationships are calculated from timestamped transitions within the same controlled test phase. Repeated timing associations are useful evidence, but do not prove causation or identify which ECU or module generated a signal.</p>
        <div style="overflow-x:auto">
          <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px">
            <thead><tr>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Signal A</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Signal B</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Observed relationship</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Independent sessions</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Matched transitions</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Average delay</th>
              <th style="padding:9px 7px;border-bottom:1px solid var(--line)">Interpretation</th>
            </tr></thead>
            <tbody id="signal-relationship-rows">
              <tr><td colspan="7" style="padding:18px 8px;color:var(--muted)">Run signal analysis to build cross-signal relationships.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
</details>


</details>

<details class="discovery-group"><summary>Message catalogue and reference</summary>
<details class="discovery-details"><summary>Discovered message catalogue</summary>
    <div class="panel">
      <div class="panel-head">
        <strong>Observed CAN messages</strong>
        <span class="metric-note" id="discovery-result-count">Loading…</span>
      </div>
      <div class="panel-body">
        <input id="discovery-filter" type="search" placeholder="Filter by CAN ID, network or interface…" style="width:100%;max-width:460px;padding:11px;border-radius:8px;border:1px solid var(--line);background:var(--bg);color:var(--text);font:inherit">
      </div>
      <div class="panel-body" style="overflow-x:auto">
        <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap">
          <thead>
            <tr>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Network</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">CAN ID</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Format</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Frames</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">First seen</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Last seen</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">DLC distribution</th>
              <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Interpretation</th>
            </tr>
          </thead>
          <tbody id="discovery-message-rows">
            <tr><td colspan="8" style="padding:18px 8px;color:var(--muted)">Loading discovered messages…</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    </details>

<details class="discovery-details"><summary>How interpretations are handled</summary>
    <div class="panel">
      <div class="panel-body">
        <div class="status-row"><span>Raw CAN frames</span><span>Retained independently</span></div>
        <div class="status-row"><span>Message catalogue</span><span>Updated as frames arrive</span></div>
        <div class="status-row"><span>Signal identification</span><span>Requires further analysis</span></div>
        <div class="status-row"><span>Confidence</span><span>Not assessed until evidence supports it</span></div>
        <div class="status-row"><span>Previous interpretations</span><span>Must remain traceable</span></div>
      </div>
    </div>
  </details>


</details>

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
    <div id="legacy-signal-activity" hidden>
    <div class="signal-activity-heading"><div><div class="eyebrow">LIVE DISCOVERY</div><h2>Signal activity</h2></div><span class="signal-activity-live-state" id="activity-monitor-state">Waiting</span></div>
    <div class="signal-activity-toolbar">
      <input id="signal-activity-filter" type="search" placeholder="Filter by CAN ID, field or interpretation…" autocomplete="off">
      <button id="signal-activity-test-window" class="signal-activity-filter-button" type="button" aria-pressed="false">Start test window</button>
      <button id="signal-activity-mark-background" class="signal-activity-filter-button" type="button" hidden>Mark session as background noise</button>
      <button id="signal-activity-toggle-background" class="signal-activity-filter-button" type="button" aria-pressed="false" hidden>Show background noise (0)</button>
      <button id="signal-activity-reset-background" class="signal-activity-filter-button" type="button" hidden>Reset background-noise exclusions</button>
      <button id="signal-activity-toggle-hidden" class="signal-activity-filter-button" type="button" aria-pressed="false">Show hidden (0)</button>
      <label class="signal-activity-toggle"><input id="signal-activity-hide-background" type="checkbox" checked> Hide baseline / background candidates</label>
    </div>
    <div class="metric-note signal-activity-summary" id="signal-activity-summary">Waiting for signal analysis.</div>
    <div id="signal-activity-list" class="signal-activity-list" style="margin-top:12px">
      <div class="placeholder"><strong>Waiting for signal candidates</strong>Complete signal analysis to populate the live activity monitor.</div>
    </div>
    </div>
  </section>

  
  <div id="validation-popover" class="validation-popover" hidden role="dialog" aria-modal="true" aria-label="Signal validation">
    <div class="validation-popover-scrim"></div>
<div class="validation-popover-panel">
        <div class="validation-popover-head"><div><strong>Signal validation</strong><div class="metric-note" id="validation-live-status">Waiting for CAN data</div></div><button type="button" class="validation-popover-close" aria-label="Close validation">×</button></div>
        <div class="panel-body">
          
          <div class="validation-controls">
            <label class="validation-candidate-hidden">Signal candidate<select id="validation-candidate-select"><option value="">Waiting for signal analysis…</option></select></label>
            <label>Interpretation label<input id="validation-label" type="text" maxlength="80" placeholder="e.g. Accelerator pedal position"></label>
            <label>Display type<select id="validation-display-type">
              <option value="binary">Binary action / switch</option>
              <option value="position">Continuous position · 0–100%</option>
              <option value="multistate">Multiple distinct states</option>
            </select></label>
            <label>Minimum value<input id="validation-minimum" type="number" min="0" step="1"></label>
            <label>Maximum value<input id="validation-maximum" type="number" min="1" step="1"></label>
            <label>Unit (optional)<input id="validation-unit" type="text" maxlength="16" placeholder="e.g. % or degrees"></label>
          </div>
          <div class="validation-display" aria-live="polite">
            <div class="validation-display-head">
              <strong id="validation-signal-title">Select a candidate</strong>
              <span id="validation-current-value" class="validation-current-value">—</span>
            </div>
            <div id="validation-binary-view" class="validation-binary-view" hidden>
              <div id="validation-binary-square" class="validation-binary-square"></div>
              <span id="validation-binary-label">Waiting for a decoded value</span>
            </div>
            <div id="validation-position-view" hidden>
              <div class="validation-bar-track"><div id="validation-position-fill" class="validation-bar-fill"></div></div>
              <div class="validation-bar-scale"><span id="validation-position-min">0</span><span id="validation-position-percent">—</span><span id="validation-position-max">100%</span></div>
              <div id="validation-position-calibration" class="validation-actions" style="margin-top:10px">
                <button type="button" class="action-button" id="validation-set-minimum">Set current value as 0%</button>
                <button type="button" class="action-button" id="validation-set-maximum">Set current value as 100%</button>
              </div>
            </div>
            <div id="validation-multistate-view" hidden>
              <div id="validation-state-current" class="validation-state-current">Waiting for a decoded value</div>
              <div id="validation-state-history" class="validation-state-history"></div>
            </div>
            <p id="validation-live-detail" class="metric-note">No live value received yet.</p>
          </div>
          <div class="validation-actions">
            <button type="button" class="action-button primary" id="validation-lock-button" disabled>Confirm and lock interpretation</button>
            <button type="button" class="action-button" id="validation-unlock-button" disabled>Unlock interpretation</button>
          </div>
          <p id="validation-confirmation-message" class="control-message">The system never locks a candidate automatically. Confirmation is saved as a versioned user decision and can be unlocked or superseded later.</p>
        </div>
      </div>
  </div>

  <section id="training" hidden>
    <div class="eyebrow">CONTROLLED OBSERVATIONS</div>
    <h2>Guided vehicle training</h2>
    <p class="intro">Record controlled, user-confirmed changes in vehicle state and compare the CAN traffic before, during and after each action.</p>
    <div class="notice">
      <strong>Safety requirements</strong><br>
      Vehicle stationary on level ground, handbrake firmly applied and engine OFF throughout. Follow each exercise's specific instructions; for gear selection, fully depress the clutch and never force the lever. Keep all window openings clear. Never perform these tests while driving. The system only listens to CAN and never transmits messages.
    </div>
    <div class="panel">
      <div class="panel-head"><strong>Training exercise</strong><span class="metric-note" id="training-readiness">Checking VAN mode…</span></div>
      <div class="panel-body">
        <div id="training-start-panel">
          <p class="metric-note"><strong>Timing:</strong> One action per step. Actions have a 5-second countdown; each recording shows its own timer. The vehicle baseline takes about 6 minutes 20 seconds.</p>
          <label for="training-protocol-select" class="metric-label">Choose an exercise</label>
          <select id="training-protocol-select" style="display:block;width:100%;margin-top:7px;padding:12px;background:var(--panel2);color:var(--text);border:1px solid var(--line);border-radius:8px;font:inherit">
            <option value="vehicle_baseline">Vehicle background baseline · required first</option>
            <optgroup label="Ignition and pedals">
              <option value="ignition">Ignition positions 0 / I / II and return transition</option>
              <option value="clutch">Clutch pedal released / depressed / released</option>
              <option value="brake">Brake pedal released / pressed / released</option>
              <option value="accelerator">Accelerator released / pressed / released</option>
            </optgroup>
            <optgroup label="Lighting">
              <option value="hazards">Hazards ON / automatic flashing / OFF</option>
            </optgroup>
            <optgroup label="Passenger window">
              <option value="passenger_window_up">Passenger window up</option>
              <option value="passenger_window_down">Passenger window down</option>
            </optgroup>
            <optgroup label="Driver window · short press">
              <option value="driver_window_up_short">Driver window up · short press</option>
              <option value="driver_window_down_short">Driver window down · short press</option>
            </optgroup>
            <optgroup label="Driver window · long press">
              <option value="driver_window_up_long">Driver window up · long press</option>
              <option value="driver_window_down_long">Driver window down · long press</option>
            </optgroup>
            <optgroup label="Six-speed manual gearbox · locked until clutch signal is verified">
              <option value="gear_1" disabled>1st gear · locked</option>
              <option value="gear_2" disabled>2nd gear · locked</option>
              <option value="gear_3" disabled>3rd gear · locked</option>
              <option value="gear_4" disabled>4th gear · locked</option>
              <option value="gear_5" disabled>5th gear · locked</option>
              <option value="gear_6" disabled>6th gear · locked</option>
              <option value="gear_reverse" disabled>Reverse gear · locked</option>
            </optgroup>
            <optgroup label="Doors">
              <option value="driver_door">Driver door · open / closed</option>
              <option value="passenger_door">Passenger door · open / closed</option>
              <option value="sliding_door">Sliding door · open / closed</option>
            </optgroup>
            <optgroup label="Central locking">
              <option value="front_doors_lock">Front doors · locked / unlocked</option>
              <option value="all_doors_lock">All doors · locked / unlocked</option>
              <option value="lock_button">Dashboard LOCK button pressed</option>
              <option value="unlock_button">Dashboard UNLOCK button pressed</option>
            </optgroup>
            <optgroup label="Infotainment menu buttons">
              <option value="infotainment_left">LEFT</option>
              <option value="infotainment_right">RIGHT</option>
              <option value="infotainment_up">UP</option>
              <option value="infotainment_down">DOWN</option>
              <option value="infotainment_ok">OK</option>
            </optgroup>
            <optgroup label="Steering-wheel controls · speed limiter">
              <option value="speed_limiter">LIM / speed limiter</option>
              <option value="speed_limiter_plus">SET / +</option>
              <option value="speed_limiter_minus">SET / −</option>
            </optgroup>
            <optgroup label="Steering-wheel controls · cruise control">
              <option value="cruise_control">Cruise control ON / OFF</option>
              <option value="cruise_set_plus">SET / +</option>
              <option value="cruise_set_minus">SET / −</option>
              <option value="cruise_resume">RES</option>
              <option value="cruise_cancel">CANCEL</option>
            </optgroup>
          </select>
          <details style="margin-top:12px"><summary class="metric-note" style="cursor:pointer">Exercise overview and safety instructions</summary>
          <div id="training-protocol-preview" class="panel" style="margin-top:10px">
            <div class="panel-body">
              <strong id="training-preview-title">Loading exercise instructions…</strong>
              <p id="training-preview-description" class="metric-note"></p>
              <ol id="training-preview-phases" style="padding-left:22px;line-height:1.6"></ol>
            </div>
          </div>
          </details>
          <div class="metric-note" style="margin-top:10px">Starting an exercise automatically starts a new physical HS-CAN capture in verified listen-only mode. Stop any existing capture first. Some body functions may be carried on MS-CAN, which this current setup does not record.</div>
          <div class="control-grid"><button type="button" class="action-button primary" id="training-start-button" onclick="startTraining()">Start guided training</button></div>
        </div>
        <div id="training-active-panel" hidden>
          <div class="status-row"><span id="training-progress">Phase 1 of 3</span><span id="training-session-label">Session —</span></div>
          <div style="height:7px;background:var(--bg);border-radius:6px;overflow:hidden;margin:12px 0 18px"><div id="training-progress-bar" style="height:100%;width:0;background:var(--accent);transition:width .2s"></div></div>
          <div class="eyebrow">CURRENT INSTRUCTION</div>
          <div id="training-phase-visual" role="img" aria-label="Illustration of the current action"></div>
          <h3 id="training-phase-title" style="font-size:20px;margin:8px 0">Waiting for training session</h3>
          <p id="training-phase-instruction" style="font-size:16px;line-height:1.4;color:var(--text);margin:8px 0"></p>
          <div class="metric-note" id="training-phase-started"></div>
          <div id="training-countdown" style="font-size:30px;font-weight:700;font-variant-numeric:tabular-nums;margin:12px 0" aria-live="off"></div>
          <div class="control-grid">
            <button type="button" class="action-button primary" id="training-next-button" onclick="advanceTraining()">I've completed this step</button>
            <button type="button" class="action-button danger" id="training-abort-button" onclick="abortTraining()">Abandon training</button>
          </div>
        </div>
        <div id="training-message" class="control-message" role="status" aria-live="polite">Guided training is available only in verified VAN mode.</div>
      </div>
    </div>
    <details id="training-session-details" style="margin-top:18px"><summary style="cursor:pointer;font-weight:600;padding:10px 0">Session details and CAN evidence</summary>
    <div class="panel" id="training-results-panel">
      <div class="panel-head">
        <strong id="training-results-heading">Training session evidence</strong>
        <span class="metric-note" id="training-results-status">—</span>
      </div>
      <div class="panel-body">
        <div class="status-row"><span>Frames saved</span><strong id="training-result-frames">0</strong></div>
        <div class="status-row"><span>Distinct CAN IDs observed</span><strong id="training-result-ids">0</strong></div>
        <div class="status-row"><span>Capture source</span><strong id="training-result-source">HS-CAN · can0 · receive-only</strong></div>
      </div>
      <div class="panel-body" style="overflow-x:auto">
        <table style="width:100%;border-collapse:collapse;text-align:left;white-space:nowrap">
          <thead><tr>
            <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Phase</th>
            <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Frames saved</th>
            <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Distinct IDs</th>
            <th style="padding:10px 8px;border-bottom:1px solid var(--line)">Per-ID frames / distinct payloads</th>
          </tr></thead>
          <tbody id="training-phase-result-rows">
            <tr><td colspan="4" style="padding:18px 8px;color:var(--muted)">Waiting for phase evidence…</td></tr>
          </tbody>
        </table>
      </div>
      <div class="panel-body">
        <div class="metric-note">Payload variants count distinct complete byte sequences for each CAN ID in that phase. This helps distinguish repeated traffic from changing payloads, but does not decode byte meanings or prove a signal's purpose. A missing ID on this HS-CAN capture does not rule out activity on MS-CAN.</div>
      </div>
    </div>
    <div class="panel" style="margin-top:16px">
      <div class="panel-head">
        <strong>Vehicle baseline comparison</strong>
        <button type="button" class="action-button" onclick="loadBaselineComparisons()">Compare all recorded tests</button>
      </div>
      <div class="panel-body">
        <div id="baseline-comparison-status" class="metric-note">Compare previous and future training sessions against the saved ignition-state baseline.</div>
        <div id="baseline-comparison-results"></div>
      </div>
    </div>
    <div class="section-title">How the evidence is stored</div>
    <div class="panel"><div class="panel-body">
      <div class="status-row"><span>User action</span><span>Stored as a confirmed label</span></div>
      <div class="status-row"><span>CAN evidence</span><span>Raw frames retained unchanged</span></div>
      <div class="status-row"><span>Phase boundaries</span><span>Capture and frame ID ranges recorded</span></div>
      <div class="status-row"><span>Interpretation</span><span>Not automatically assigned to a CAN signal</span></div>
    </div></div>
    </details>
  </section>

  <section id="hardware" hidden>
    <div class="eyebrow">CONNECTIONS</div><h2>Hardware and configuration</h2>
    <p class="intro">The physical adapter and Linux network interface detected by the Raspberry Pi.</p>
    <div class="panel"><div class="panel-head"><strong>CANable USB adapter</strong></div><div class="panel-body">
      <div class="status-row"><span>USB identity</span><span>1d50:606f</span></div>
      <div class="status-row"><span>Adapter detection</span><span id="hardware-adapter">—</span></div>
      <div class="status-row"><span>Linux interface</span><span id="hardware-interface">—</span></div>
      <div class="status-row"><span>Interface state</span><span id="hardware-state">—</span></div>
      <pre id="interface-details">Waiting for hardware information…</pre>
    </div></div>
    <div class="panel">
      <div class="panel-head">
        <strong>Automatic HS-CAN receiver</strong>
        <span class="metric-note">Receive-only · listen-only</span>
      </div>
      <div class="panel-body">
        <p class="metric-note">The Pi automatically configures and starts the receiver in VAN mode. It retries when the CANable is disconnected or the interface is unavailable. No routine start, stop, bitrate sweep or manual configuration is required.</p>
        <div class="status-row">
          <span>Configured bitrate</span>
          <span id="can-bitrate-status">Checking…</span>
        </div>
        <div class="status-row">
          <span>Listen-only protection</span>
          <span id="can-mode-status">Checking…</span>
        </div>
        <div class="status-row">
          <span>Interface running</span>
          <span id="can-running-status">Checking…</span>
        </div>
        <div id="can-control-message" class="control-message"
          role="status" aria-live="polite">
          Checking automatic receiver…
        </div>
      </div>
    </div>
    <div class="panel">
      <div class="panel-head"><strong>System diagnostic report</strong><span class="metric-note">Read-only · no CAN transmission</span></div>
      <div class="panel-body">
        <p class="metric-note">Generate a report containing adapter, interface, receiver, database and service health information. Raw CAN frame payloads are never included.</p>
        <a class="action-button primary" href="/api/diagnostics/report" style="display:inline-flex;align-items:center;text-decoration:none">Generate diagnostic report</a>
      </div>
    </div>
    <div class="notice" id="can-mode-notice">
      Listening starts automatically in VAN mode using verified listen-only protection.
      The application never transmits CAN messages.
    </div>
  </section>
  <footer>CAN Intelligence · Local vehicle research system · <span id="updated">Waiting for first update</span></footer>
</main>

<div id="training-overlay" hidden role="dialog" aria-modal="true" aria-labelledby="training-phase-title">
  <div id="training-overlay-content"></div>
</div>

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
    setText('monitor-mode-title', selectedCaptureMode === 'HOME' ? 'HOME mode · virtual testing' : selectedCaptureMode === 'VAN' ? 'VAN mode · passive HS-CAN' : 'Capture mode unavailable');
    setText('capture-source-note', selectedCaptureInterface ? 'Read from ' + selectedCaptureInterface : 'No capture interface selected');
    setText('capture-controls-source', selectedCaptureInterface || 'No interface');
    setText('capture-controls-title', selectedCaptureMode === 'VAN' ? 'Physical HS-CAN capture controls' : selectedCaptureMode === 'HOME' ? 'Virtual capture controls' : 'Capture controls');

    setText('adapter', s.adapter_connected ? 'Detected' : 'Missing');
    setText('adapter-note', s.adapter_connected ? 'CANable V2 · gs_usb' : 'USB adapter not detected');
    setText('interface', s.interface_exists ? s.interface_state.toUpperCase() : 'Missing');
    setText('interface-note', s.interface_exists ? 'Linux interface can0' : 'can0 not present');
    setText('frames', s.database_frames.toLocaleString());
    setText('signals', s.database_signals.toLocaleString());
    setText('captures', s.database_captures.toLocaleString());
    setText('messages', s.database_messages.toLocaleString());
    setText('usb-detail', s.adapter_connected ? 'Detected · 1d50:606f' : 'Not detected');
    setText('can-detail', s.interface_exists ? s.interface_state : 'Not present');
    setText('db-frames', s.database_frames.toLocaleString());
    setText('db-captures', s.database_captures.toLocaleString());
    setText('db-messages', s.database_messages.toLocaleString());
    setText('db-signals', s.database_signals.toLocaleString());
    setText('hardware-adapter', s.adapter_connected ? 'Connected' : 'Not detected');
    setText('hardware-interface', s.interface_exists ? 'can0 present' : 'Not present');
    setText('hardware-state', s.interface_state || 'Unknown');
    setText('interface-details', s.interface_details || 'No interface details available');
    setText('clock', new Date(s.server_time).toLocaleTimeString());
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

/* Virtual capture monitor */

let captureDisplayPaused = false;
let captureFramesRequestRunning = false;

function setCaptureMessage(message, type = '') {
  const element = $('capture-control-message');
  element.textContent = message;
  element.className = 'control-message' + (type ? ' ' + type : '');
}

async function refreshCapture() {
  try {
    const response = await fetch('/api/capture/status', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);

    const s = await response.json();
    const receiverWasRunning = captureIsRunning;
    captureIsRunning = s.running === true;

    setText('capture-state', s.running ? 'Running' : 'Stopped');
    setText('capture-interface', 'Interface: ' + (s.interface || 'None'));
    setText('capture-received', Number(s.frames_received || 0).toLocaleString());
    setText('capture-saved', Number(s.frames_saved || 0).toLocaleString());

    setText(
      'capture-last',
      s.last_frame_at ? new Date(s.last_frame_at).toLocaleTimeString() : '—'
    );

    setText(
      'capture-started',
      s.started_at ? 'Started ' + new Date(s.started_at).toLocaleTimeString() : 'Not started'
    );

    if (s.error) {
      setCaptureMessage('Capture error: ' + s.error, 'error');
    } else if (s.running) {
      setCaptureMessage('Capturing from ' + (s.interface || selectedCaptureInterface) + (selectedCaptureMode === 'VAN' ? ' in passive listen-only mode.' : ' for virtual testing.'), 'success');
    } else if (!selectedCaptureInterface) {
      setCaptureMessage("No capture source is selected. Check the active network mode.", "error");
    } else if (!selectedCaptureAvailable) {
      setCaptureMessage(selectedCaptureMode === "VAN" ? "CANable adapter or can0 interface is not available." : "The virtual CAN interface is not available or UP.", "error");
    } else if (!s.capture_id) {
      setCaptureMessage('Waiting for the selected capture source.');
    } else {
      setCaptureMessage('The automatic receiver is waiting to reconnect. Stored frames remain in the database.', 'error');
    }

    if (!captureDisplayPaused) {
      await refreshCaptureFrames();
    }
    if (receiverWasRunning !== captureIsRunning && !$('training').hidden) {
      refreshTraining();
    }
  } catch (error) {
    setCaptureMessage('Unable to read capture status: ' + error.message, 'error');
  }
}

async function refreshCaptureFrames() {
  if (captureDisplayPaused || captureFramesRequestRunning) return;

  captureFramesRequestRunning = true;

  try {
    const response = await fetch('/api/capture/frames', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);

    const result = await response.json();
    const frames = result.frames || [];
    const filter = $('capture-filter').value.trim().toUpperCase();

    const visibleFrames = frames.filter(frame => {
      return !filter || frame.can_id_hex.toUpperCase().includes(filter);
    });

    const tbody = $('capture-frame-rows');
    tbody.replaceChildren();

    if (visibleFrames.length === 0) {
      const row = document.createElement('tr');
      const cell = document.createElement('td');
      cell.colSpan = 6;
      cell.style.padding = '18px 8px';
      cell.style.color = 'var(--muted)';
      cell.textContent = frames.length ? 'No frames match this CAN ID filter.' : 'No captured frames yet.';
      row.appendChild(cell);
      tbody.appendChild(row);
    } else {
      visibleFrames.forEach(frame => {
        const row = document.createElement('tr');

        const values = [
          new Date(frame.timestamp).toLocaleTimeString(),
          frame.interface,
          frame.can_id_hex,
          frame.extended ? '29-bit' : '11-bit',
          String(frame.dlc),
          frame.remote ? 'Remote frame' : (frame.error ? 'Error frame' : frame.data)
        ];

        values.forEach(value => {
          const cell = document.createElement('td');
          cell.style.padding = '10px 8px';
          cell.style.borderBottom = '1px solid var(--line)';
          cell.style.whiteSpace = 'nowrap';
          cell.textContent = value;
          row.appendChild(cell);
        });

        tbody.appendChild(row);
      });
    }

    setText(
      'capture-frame-count',
      visibleFrames.length + ' displayed' + (filter ? ' · filtered' : '')
    );
  } catch (error) {
    setCaptureMessage('Unable to load captured frames: ' + error.message, 'error');
  } finally {
    captureFramesRequestRunning = false;
  }
}

function toggleCapturePause() {
  captureDisplayPaused = !captureDisplayPaused;

  $('capture-pause-button').textContent =
    captureDisplayPaused ? 'Resume display' : 'Pause display';

  if (captureDisplayPaused) {
    setCaptureMessage('Display paused. Background capture continues.', 'success');
  } else {
    setCaptureMessage('Display resumed. Refreshing stored frames.', 'success');
    refreshCaptureFrames();
  }
}

/* Database and discovery screens */

let discoveredMessages = [];
let signalCandidateTotal = 0;

function formatDatabaseTime(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

function addDatabaseCell(row, value) {
  const cell = document.createElement('td');
  cell.style.padding = '10px 12px';
  cell.style.borderBottom = '1px solid var(--line)';
  cell.textContent = value === null || value === undefined || value === ''
    ? '—'
    : String(value);
  row.appendChild(cell);
}

function showDatabaseTableMessage(tbodyId, columns, message) {
  const body = $(tbodyId);
  if (!body) return;

  const row = document.createElement('tr');
  const cell = document.createElement('td');
  cell.colSpan = columns;
  cell.style.padding = '14px 12px';
  cell.style.color = 'var(--muted)';
  cell.textContent = message;
  row.appendChild(cell);
  body.replaceChildren(row);
}

async function refreshDatabase() {
  try {
    const responses = await Promise.all([
      fetch('/api/database/summary', {cache:'no-store'}),
      fetch('/api/database/captures', {cache:'no-store'}),
      fetch('/api/database/frames?limit=50', {cache:'no-store'})
    ]);

    for (const response of responses) {
      if (!response.ok) throw new Error('Database API returned HTTP ' + response.status);
    }

    const [summary, captureData, frameData] = await Promise.all(
      responses.map(response => response.json())
    );

    setText('db-frames', Number(summary.frames || 0).toLocaleString());
    setText('db-captures', Number(summary.captures || 0).toLocaleString());
    setText('db-networks', Number(summary.networks || 0).toLocaleString());
    setText('db-messages', Number(summary.messages || 0).toLocaleString());
    setText('db-signals', Number(summary.signals || 0).toLocaleString());
    setText('db-observations', Number(summary.observations || 0).toLocaleString());

    const captures = captureData.captures || [];
    const captureBody = $('db-capture-rows');

    if (captures.length === 0) {
      showDatabaseTableMessage('db-capture-rows', 6, 'No capture sessions recorded.');
    } else {
      captureBody.replaceChildren();
      for (const capture of captures) {
        const row = document.createElement('tr');
        const network = [capture.interface, capture.network_name]
          .filter(Boolean).join(' / ');
        const bitrate = capture.bitrate === null
          ? '—'
          : Number(capture.bitrate) % 1000 === 0
            ? (Number(capture.bitrate) / 1000).toLocaleString() + ' kbit/s'
            : Number(capture.bitrate).toLocaleString() + ' bit/s';

        addDatabaseCell(row, formatDatabaseTime(capture.started_at));
        addDatabaseCell(row, network);
        addDatabaseCell(row, capture.mode);
        addDatabaseCell(row, bitrate);
        addDatabaseCell(row, Number(capture.frame_count || 0).toLocaleString());
        addDatabaseCell(row, capture.ended_at
          ? (String(capture.description || '').includes('[interrupted by application restart]')
            ? 'Interrupted · ' + formatDatabaseTime(capture.ended_at)
            : formatDatabaseTime(capture.ended_at))
          : 'In progress');
        captureBody.appendChild(row);
      }
    }
    setText('db-capture-count',  'Showing ' + captures.length + ' recent sessions');

    const frames = frameData.frames || [];
    const frameBody = $('db-frame-rows');

    if (frames.length === 0) {
      showDatabaseTableMessage('db-frame-rows', 7, 'No raw frames recorded.');
    } else {
      frameBody.replaceChildren();
      for (const frame of frames) {
        const row = document.createElement('tr');
        let data = frame.data || '—';
        if (frame.remote) data = 'RTR frame';
        if (frame.error) data = 'Error frame';

        addDatabaseCell(row, formatDatabaseTime(frame.timestamp));
        addDatabaseCell(row, frame.interface);
        addDatabaseCell(row, frame.capture_id ? '#' + frame.capture_id : '—');
        addDatabaseCell(row, frame.can_id);
        addDatabaseCell(row, frame.format);
        addDatabaseCell(row, frame.dlc);
        addDatabaseCell(row, data);
        frameBody.appendChild(row);
      }
    }
    setText('db-frame-count', 'Showing ' + frames.length + ' recent frames');
  } catch (error) {
    setText('db-capture-count', 'Unable to load capture history');
    setText('db-frame-count', 'Unable to load raw frames');
    showDatabaseTableMessage('db-capture-rows', 6, 'Database error: ' + error.message);
    showDatabaseTableMessage('db-frame-rows', 7, 'Database error: ' + error.message);
  }
}

async function refreshSignalAnalysis() {
  try {
    const responses = await Promise.all([
      fetch('/api/analysis/status', {cache:'no-store'}),
      fetch('/api/discoveries/candidates', {cache:'no-store'})
    ]);
    for (const response of responses) {
      if (!response.ok) throw new Error('Analysis API returned HTTP ' + response.status);
    }
    const [status, candidateData] = await Promise.all(
      responses.map(response => response.json())
    );
    const candidates = candidateData.candidates || [];
    signalCandidateTotal = Number(status.candidate_count || 0);
    const running = status.status === 'running';
    $('analysis-start-button').disabled = running;
    $('analysis-progress').value = Number(status.progress || 0);
    setText('analysis-candidate-count', Number(status.candidate_count || 0).toLocaleString() + ' candidates');
    if (!status.id) {
      setText('analysis-status-label', 'Not yet run');
      setText('analysis-progress-text', 'No analysis has been run.');
      setText('analysis-control-message', 'Analysis has not started.');
    } else {
      setText('analysis-status-label', status.status);
      setText('analysis-progress-text',
        Number(status.processed_messages || 0).toLocaleString() + ' of ' +
        Number(status.total_messages || 0).toLocaleString() + ' messages processed · ' +
        Number(status.progress || 0).toFixed(1) + '%');
      setText('analysis-control-message',
        status.error || (running ? 'Analysis is running. Live capture continues independently.' :
          status.status === 'completed' ? 'Analysis completed for the stored frame snapshot.' :
          'Analysis did not complete successfully.'));
    }
    const body = $('analysis-candidate-rows');
    if (candidates.length === 0) {
      showDatabaseTableMessage('analysis-candidate-rows', 8,
        status.id ? 'No variable fields met the current evidence threshold.' :
          'Run analysis to identify changing fields.');
    } else {
      body.replaceChildren();
      for (const candidate of candidates) {
        const row = document.createElement('tr');
        addDatabaseCell(row, candidate.network_name);
        addDatabaseCell(row, candidate.can_id + ' · ' + candidate.format);
        addDatabaseCell(row, 'Byte ' + Math.floor(candidate.start_bit / 8) +
          ' · ' + candidate.bit_length + '-bit · ' + candidate.byte_order);
        addDatabaseCell(row, Number(candidate.samples).toLocaleString());
        addDatabaseCell(row, Number(candidate.unique_values).toLocaleString());
        addDatabaseCell(row, candidate.minimum + '–' + candidate.maximum);
        addDatabaseCell(row, (Number(candidate.change_rate) * 100).toFixed(1) + '%');
        addDatabaseCell(row, (Number(candidate.confidence) * 100).toFixed(1) + '%');
        body.appendChild(row);
      }
    }
    setText('analysis-result-count', candidates.length.toLocaleString() + ' shown · maximum 200');
  } catch (error) {
    setText('analysis-status-label', 'Unavailable');
    setText('analysis-control-message', 'Unable to load analysis: ' + error.message);
  }
}

function renderVehicleFunctionCards(observations, attributions, stateInterpretations) {
  const attributionByCandidate = new Map((attributions || []).map(item => [String(item.candidate_id), item]));
  const stateInterpretationKeys = new Set((stateInterpretations || []).map(item => String(item.candidate_id) + '|' + item.protocol));
  const repeatableStateInterpretationKeys = new Set((stateInterpretations || []).filter(item => item.classification === 'repeatable_state_mapping').map(item => String(item.candidate_id) + '|' + item.protocol));
  const target = $('vehicle-function-cards');
  if (!target) return;
  target.replaceChildren();

  const definitions = [
    ['hazards', 'Hazard warning lights', 'Hazard switch and automatic flashing behaviour'],
    ['brake', 'Brake pedal', 'Brake pedal pressed and released states'],
    ['clutch', 'Clutch pedal', 'Clutch pedal pressed and released states'],
    ['accelerator', 'Accelerator pedal', 'Accelerator pedal position changes'],
    ['ignition', 'Ignition system', 'Ignition positions and transitions'],
    ['passenger_window_up', 'Passenger window · up', 'Passenger window raising behaviour'],
    ['passenger_window_down', 'Passenger window · down', 'Passenger window lowering behaviour'],
    ['driver_window_up_short', 'Driver window · short up', 'Short-press driver window raising behaviour'],
    ['driver_window_down_short', 'Driver window · short down', 'Short-press driver window lowering behaviour'],
    ['driver_window_up_long', 'Driver window · long up', 'Long-press driver window raising behaviour'],
    ['driver_window_down_long', 'Driver window · long down', 'Long-press driver window lowering behaviour'],
    ['gear_1', 'First gear', 'First-gear selection and return to neutral'],
    ['gear_2', 'Second gear', 'Second-gear selection and return to neutral'],
    ['gear_3', 'Third gear', 'Third-gear selection and return to neutral'],
    ['gear_4', 'Fourth gear', 'Fourth-gear selection and return to neutral'],
    ['gear_5', 'Fifth gear', 'Fifth-gear selection and return to neutral'],
    ['gear_6', 'Sixth gear', 'Sixth-gear selection and return to neutral'],
    ['gear_reverse', 'Reverse gear', 'Reverse selection and return to neutral'],
    ['driver_door', 'Driver door', 'Driver door open and closed states'],
    ['passenger_door', 'Passenger door', 'Passenger door open and closed states'],
    ['sliding_door', 'Sliding door', 'Sliding door open and closed states'],
    ['lock_button', 'Central locking', 'Lock and unlock control behaviour'],
    ['unlock_button', 'Unlock control', 'Unlock button behaviour']
  ];
  const training = observations.filter(item => item.context_type === 'training');
  const groups = new Map();
  for (const item of training) {
    const phaseKey = String(item.phase_key || '');
    const definition = definitions.find(([prefix]) => phaseKey === prefix || phaseKey.startsWith(prefix + '_'));
    if (!definition) continue;
    const key = definition[0];
    if (!groups.has(key)) groups.set(key, {definition, candidates:new Set(), binary:new Set(), repeatableBinary:new Set(), controlCycles:new Set(), repeatableCycles:new Set(), periodicToggles:new Set(), repeatablePeriodicToggles:new Set(), momentaryPulses:new Set(), repeatableMomentaryPulses:new Set(), multistateEncodings:new Set(), stateMappings:new Set(), repeatableStateMappings:new Set(), eventSpecific:new Set(), eventAssociated:new Set(), multiEvent:new Set(), backgroundConfounded:new Set(), sessions:new Set(), observations:0, items:[]});
    const group = groups.get(key);
    group.items.push(item);
    group.candidates.add(String(item.candidate_id));
    if (stateInterpretationKeys.has(String(item.candidate_id) + '|' + key)) group.stateMappings.add(String(item.candidate_id));
    if (repeatableStateInterpretationKeys.has(String(item.candidate_id) + '|' + key)) group.repeatableStateMappings.add(String(item.candidate_id));
    const attribution = attributionByCandidate.get(String(item.candidate_id));
    if (attribution?.classification === 'event_specific_repeatable') group.eventSpecific.add(String(item.candidate_id));
    if (attribution?.classification === 'event_associated_repeatable') group.eventAssociated.add(String(item.candidate_id));
    if (attribution?.classification === 'multi_event_associated') group.multiEvent.add(String(item.candidate_id));
    if (attribution?.classification === 'background_confounded') group.backgroundConfounded.add(String(item.candidate_id));
    if (item.signal_classification === 'binary_state_change_candidate' || item.signal_classification === 'repeatable_binary_behaviour') group.binary.add(String(item.candidate_id));
    if (item.signal_classification === 'repeatable_binary_behaviour') group.repeatableBinary.add(String(item.candidate_id));
    if (item.control_sequence_classification === 'control_cycle_candidate' || item.control_sequence_classification === 'repeatable_control_cycle') group.controlCycles.add(String(item.candidate_id));
    if (item.control_sequence_classification === 'repeatable_control_cycle') group.repeatableCycles.add(String(item.candidate_id));
    if (item.periodic_classification === 'periodic_toggle_candidate' || item.periodic_classification === 'repeatable_periodic_toggle') group.periodicToggles.add(String(item.candidate_id));
    if (item.periodic_classification === 'repeatable_periodic_toggle') group.repeatablePeriodicToggles.add(String(item.candidate_id));
    if (item.momentary_pulse_classification === 'momentary_pulse_candidate' || item.momentary_pulse_classification === 'repeatable_momentary_pulse') group.momentaryPulses.add(String(item.candidate_id));
    if (item.momentary_pulse_classification === 'repeatable_momentary_pulse') group.repeatableMomentaryPulses.add(String(item.candidate_id));
    if (item.state_encoding_classification === 'repeatable_multistate_encoding') group.multistateEncodings.add(String(item.candidate_id));
    if (item.training_session_id) group.sessions.add(String(item.training_session_id));
    group.observations++;
  }

  const contextualIDs = new Set(observations.map(item => String(item.candidate_id)));
  const unclassified = Math.max(0, signalCandidateTotal - contextualIDs.size);

  for (const group of groups.values()) {
    const card = document.createElement('article');
    card.className = 'card function-card';
    card.setAttribute('role', 'button');
    card.tabIndex = 0;
    card.style.cursor = 'pointer';
    card.addEventListener('click', () => showFunctionEvidence(group));
    card.addEventListener('keydown', event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); showFunctionEvidence(group); } });
    const heading = document.createElement('h3');
    heading.textContent = group.definition[1];
    const count = document.createElement('div');
    count.className = 'function-count';
    count.textContent = group.candidates.size.toLocaleString();
    const note = document.createElement('div');
    note.className = 'function-note';
    note.textContent = group.definition[2] + '. ' + group.sessions.size.toLocaleString() +
      ' supporting training session(s); ' + group.observations.toLocaleString() + ' contextual observations; ' +
      group.binary.size.toLocaleString() + ' binary state-change candidate(s), including ' +
      group.repeatableBinary.size.toLocaleString() + ' repeated across sessions; ' +
      group.controlCycles.size.toLocaleString() + ' show a complete two-cycle press/hold/return pattern, including ' +
      group.repeatableCycles.size.toLocaleString() + ' reproduced across independent sessions; ' +
      group.periodicToggles.size.toLocaleString() + ' show periodic binary toggling, including ' +
      group.repeatablePeriodicToggles.size.toLocaleString() + ' reproduced across independent sessions; ' +
      group.momentaryPulses.size.toLocaleString() + ' show a brief press-phase pulse, including ' +
      group.repeatableMomentaryPulses.size.toLocaleString() + ' reproduced across independent sessions; ' +
      group.multistateEncodings.size.toLocaleString() + ' show repeatable multi-state numeric encoding; ' +
      group.stateMappings.size.toLocaleString() + ' have a complete baseline/action state mapping, including ' +
      group.repeatableStateMappings.size.toLocaleString() + ' reproduced across independent sessions. ' +
      group.eventSpecific.size.toLocaleString() + ' meet event-specific repeatability criteria; ' +
      group.eventAssociated.size.toLocaleString() + ' are repeatably event-associated; ' +
      group.multiEvent.size.toLocaleString() + ' respond across multiple protocols; ' +
      group.backgroundConfounded.size.toLocaleString() + ' also change during the ignition baseline.';
    const status = document.createElement('span');
    status.className = 'function-status';
    status.textContent = group.sessions.size > 1 ? 'Repeated candidate evidence' : 'Candidate evidence';
    card.append(heading, count, note, status);
    target.appendChild(card);
  }

  if (unclassified > 0 || groups.size === 0) {
    const card = document.createElement('article');
    card.className = 'card function-card';
    const heading = document.createElement('h3');
    heading.textContent = 'Unclassified signal candidates';
    const count = document.createElement('div');
    count.className = 'function-count';
    count.textContent = unclassified.toLocaleString();
    const note = document.createElement('div');
    note.className = 'function-note';
    note.textContent = 'Variable fields without a supported association to one of the recorded vehicle-function exercises.';
    const status = document.createElement('span');
    status.className = 'function-status';
    status.textContent = 'Unclassified';
    card.append(heading, count, note, status);
    target.appendChild(card);
  }
  if (groups.size === 0 && unclassified === 0) {
    target.innerHTML = '<div class="placeholder" style="grid-column:1/-1">No vehicle-function candidates yet. Run signal analysis and complete controlled exercises to build evidence.</div>';
  }
}

function showFunctionEvidence(group) {
  const panel = $('vehicle-function-evidence');
  const body = $('vehicle-function-evidence-body');
  if (!panel || !body) return;
  setText('vehicle-function-evidence-title', group.definition[1] + ' · signal evidence');
  body.replaceChildren();

  const intro = document.createElement('p');
  intro.className = 'metric-note';
  intro.textContent = 'These candidates are associated with the controlled ' + group.definition[1].toLowerCase() +
    ' exercise. Association is not, by itself, proof of the physical function.';
  body.appendChild(intro);

  const tableWrap = document.createElement('div');
  tableWrap.style.overflowX = 'auto';
  const table = document.createElement('table');
  table.style.cssText = 'width:100%;border-collapse:collapse;text-align:left;white-space:nowrap';
  const header = document.createElement('tr');
  ['CAN ID','Signal location','Classification','Control sequence','Sequence score','Sequence reason','Periodicity','Estimated cycle','Toggle interval CV','Periodic sessions','Momentary pulse','Pulse duration','Pulse sessions','Multi-state encoding','State count','State mapping','State sessions','Observed values','Training phase','Samples','Transitions','First → last','Stable start','Stable end','Supporting sessions','Sequence sessions','Sequence confirmed','Changed sessions','Evidence score','Reason'].forEach(label => {
    const th = document.createElement('th');
    th.textContent = label;
    th.style.cssText = 'padding:9px 7px;border-bottom:1px solid var(--line)';
    header.appendChild(th);
  });
  const thead = document.createElement('thead');
  thead.appendChild(header);
  const tbody = document.createElement('tbody');
  const candidates = new Map();
  for (const item of group.items) {
    const key = String(item.candidate_id);
    if (!candidates.has(key)) candidates.set(key, []);
    candidates.get(key).push(item);
  }
  for (const items of candidates.values()) {
    for (const item of items) {
      const row = document.createElement('tr');
      const location = item.bit_length === 1
        ? 'Bit ' + item.start_bit
        : 'Bit ' + item.start_bit + ' · ' + item.bit_length + '-bit · ' + item.byte_order;
      let values = '—';
      try { values = Object.keys(item.value_counts || {}).sort().join(', '); } catch (_) {}
      const cells = [
        item.can_id + ' · ' + item.format,
        location,
        item.signal_classification || 'Unclassified',
        item.control_sequence_classification || '—',
        Number(item.control_sequence_score || 0).toFixed(0) + '/100',
        item.control_sequence_reason || '—',
        item.periodic_classification || '—',
        Number(item.estimated_cycle_seconds || 0) > 0 ? Number(item.estimated_cycle_seconds).toFixed(2) + ' s' : '—',
        item.timing_valid ? Number(item.transition_interval_cv || 0).toFixed(3) : '—',
        Number(item.periodic_supporting_sessions || 0).toLocaleString(),
        item.momentary_pulse_classification || '—',
        Number(item.momentary_pulse_duration_seconds || 0) > 0 ? Number(item.momentary_pulse_duration_seconds).toFixed(3) + ' s' : '—',
        Number(item.momentary_pulse_supporting_sessions || 0).toLocaleString(),
        item.state_encoding_classification || '—',
        Number(item.state_encoding_state_count || 0).toLocaleString(),
        item.state_encoding_state_map || '—',
        Number(item.state_encoding_supporting_sessions || 0).toLocaleString(),
        values,
        item.phase_key,
        Number(item.sample_count || 0).toLocaleString(),
        Number(item.transition_count || 0).toLocaleString(),
        String(item.first_value ?? '—') + ' → ' + String(item.last_value ?? '—'),
        Math.round(Number(item.leading_run_fraction || 0) * 100) + '%',
        Math.round(Number(item.trailing_run_fraction || 0) * 100) + '%',
        Number(item.supporting_sessions || 0).toLocaleString(),
        Number(item.control_sequence_supporting_sessions || 0).toLocaleString(),
        Number(item.control_sequence_confirmed_sessions || 0).toLocaleString(),
        Number(item.changed_sessions || 0).toLocaleString(),
        Number(item.evidence_score || 0).toFixed(0) + '/100',
        item.classification_reason || 'Further evidence required'
      ];
      cells.forEach(value => {
        const td = document.createElement('td');
        td.textContent = String(value);
        td.style.cssText = 'padding:9px 7px;border-bottom:1px solid var(--line);vertical-align:top';
        row.appendChild(td);
      });
      tbody.appendChild(row);
    }
  }
  table.append(thead, tbody);
  tableWrap.appendChild(table);
  body.appendChild(tableWrap);
  const reason = document.createElement('p');
  reason.className = 'metric-note';
  reason.textContent = group.items.find(item => item.classification_reason)?.classification_reason || '';
  body.appendChild(reason);
  panel.hidden = false;
  panel.scrollIntoView({behavior:'smooth', block:'start'});
}

$('vehicle-function-evidence-close')?.addEventListener('click', () => { $('vehicle-function-evidence').hidden = true; });

function renderSignalGroups(groups) {
  const container = $('signal-group-list');
  if (!container) return;
  container.replaceChildren();
  if (!groups.length) {
    const empty = document.createElement('p');
    empty.className = 'metric-note';
    empty.textContent = 'No event-related signal groups have met the repeatability and shared-session requirements yet.';
    container.appendChild(empty);
    setText('signal-group-count', 'No groups established');
    return;
  }
  for (const group of groups) {
    const article = document.createElement('article');
    article.style.cssText = 'border:1px solid var(--line);border-radius:10px;padding:12px;margin:10px 0';
    const heading = document.createElement('strong');
    heading.textContent = 'Event group · ' + group.members.length + ' signals';
    article.appendChild(heading);
    const phase = document.createElement('p');
    phase.className = 'metric-note';
    phase.textContent = 'Test phase: ' + String(group.phase_key || '').replace(/_observed_repeat_\d+$/, '').replace(/_/g, ' ');
    article.appendChild(phase);
    const members = document.createElement('p');
    members.textContent = group.members.map(member =>
      member.can_id + ' · bit ' + member.start_bit + ' (' + member.bit_length + '-bit) · ' +
      (member.temporal_role || 'Unclear timing')
    ).join('  |  ');
    article.appendChild(members);
    const evidence = document.createElement('p');
    evidence.className = 'metric-note';
    evidence.textContent = group.relationship_count + ' repeatable links · ' +
      group.supporting_sessions + ' shared independent sessions';
    article.appendChild(evidence);
    const reason = document.createElement('p');
    reason.className = 'metric-note';
    reason.textContent = group.reason || 'Event-related association only.';
    article.appendChild(reason);
    container.appendChild(article);
  }
  setText('signal-group-count', groups.length.toLocaleString() + ' event group(s)');
}

function renderSignalRelationships(relationships) {
  const body = $('signal-relationship-rows');
  if (!body) return;
  body.replaceChildren();
  if (!relationships.length) {
    showDatabaseTableMessage('signal-relationship-rows', 7,
      'No repeatable cross-message transition relationships have met the current evidence thresholds yet.');
    setText('signal-relationship-count', 'No relationships established');
    return;
  }
  for (const item of relationships) {
    const row = document.createElement('tr');
    const fieldA = '0x' + item.can_id_a.replace(/^0x/i, '') + ' · bit ' + item.start_bit_a;
    const fieldB = '0x' + item.can_id_b.replace(/^0x/i, '') + ' · bit ' + item.start_bit_b;
    addDatabaseCell(row, fieldA + ' · ' + item.bit_length_a + '-bit');
    addDatabaseCell(row, fieldB + ' · ' + item.bit_length_b + '-bit');
    const relation = item.relationship === 'a_precedes_b' ? 'A changes before B'
      : item.relationship === 'b_precedes_a' ? 'B changes before A'
      : 'Near-simultaneous changes';
    const status = item.evidence_status === 'repeatable' ? 'Repeatable'
      : item.evidence_status === 'inconsistent' ? 'Inconsistent' : 'Candidate';
    addDatabaseCell(row, relation + ' · ' + status);
    addDatabaseCell(row, Number(item.supporting_sessions || 0).toLocaleString() +
      ' / ' + Number(item.observed_sessions || 0).toLocaleString());
    addDatabaseCell(row, Number(item.matched_transitions || 0).toLocaleString());
    addDatabaseCell(row, Number(item.mean_lag_seconds || 0) > 0
      ? Number(item.mean_lag_seconds).toFixed(3) + ' s'
      : '≤ 25 ms');
    addDatabaseCell(row, item.reason || 'Temporal association only');
    body.appendChild(row);
  }
  setText('signal-relationship-count',
    relationships.length.toLocaleString() + ' candidate relationship(s)');
}

function renderSignalStateInterpretations(interpretations) {
  const body = $('signal-state-interpretation-rows');
  if (!body) return;
  body.replaceChildren();
  if (!interpretations.length) {
    showDatabaseTableMessage('signal-state-interpretation-rows', 7,
      'No complete repeated state transitions found yet. More completed controlled sessions may be needed.');
    setText('signal-state-interpretation-count', 'No repeatable state mappings');
    return;
  }
  const labels = {
    repeatable_state_mapping: 'Repeatable state mapping',
    state_mapping_candidate: 'Single-session candidate',
    inconsistent_state_mapping: 'Conflicting mappings'
  };
  for (const item of interpretations) {
    const row = document.createElement('tr');
    addDatabaseCell(row, item.can_id + ' · ' +
      (Number(item.bit_length) === 1 ? 'bit ' + item.start_bit :
        'bit ' + item.start_bit + ' · ' + item.bit_length + '-bit'));
    addDatabaseCell(row, item.protocol_title || item.protocol);
    addDatabaseCell(row, labels[item.classification] || item.classification);
    addDatabaseCell(row, String(item.baseline_value) + (item.baseline_label ? ' · ' + item.baseline_label : ''));
    addDatabaseCell(row, String(item.action_value) + (item.action_label ? ' · ' + item.action_label : ''));
    addDatabaseCell(row, Number(item.supporting_sessions || 0) + '/' +
      Number(item.observed_complete_sessions || 0) +
      (Number(item.conflicting_sessions || 0) ? ' · ' + item.conflicting_sessions + ' conflicting' : ''));
    addDatabaseCell(row, (item.reason || 'State transition evidence') +
      (item.return_label ? ' Return phase: ' + item.return_label + '.' : ''));
    body.appendChild(row);
  }
  setText('signal-state-interpretation-count',
    interpretations.length.toLocaleString() + ' state mapping(s)');
}

function renderSignalEventAttributions(attributions) {
  const body = $('signal-event-attribution-rows');
  if (!body) return;
  body.replaceChildren();
  if (!attributions.length) {
    showDatabaseTableMessage('signal-event-attribution-rows', 6,
      'No event-attribution evidence yet. Complete repeated controlled exercises and rerun signal analysis.');
    setText('signal-attribution-count', 'No attribution evidence');
    return;
  }
  const labels = {
    event_specific_repeatable: 'Event-specific · repeatable',
    event_associated_repeatable: 'Event-associated · repeatable',
    multi_event_associated: 'Shared across multiple events',
    background_confounded: 'Background activity detected',
    candidate_or_inconclusive: 'Candidate · inconclusive',
    insufficient_baseline_coverage: 'Incomplete ignition baseline',
    insufficient_evidence: 'Insufficient evidence'
  };
  for (const item of attributions) {
    const row = document.createElement('tr');
    addDatabaseCell(row, item.can_id + ' · ' +
      (Number(item.bit_length) === 1 ? 'bit ' + item.start_bit : 'bit ' + item.start_bit + ' · ' + item.bit_length + '-bit'));
    addDatabaseCell(row, labels[item.classification] || item.classification);
    const protocols = (item.protocols || []).map(protocol =>
      protocol.protocol + ' (' + protocol.changed_sessions + '/' + protocol.observed_sessions +
      ' sessions changed' + (protocol.repeatable ? ', repeatable' : '') + ')');
    addDatabaseCell(row, protocols.join(' · ') || 'No compatible controlled tests');
    addDatabaseCell(row, item.baseline_active
      ? 'Changing in ' + (item.baseline_active_states || []).join(', ')
      : item.baseline_complete ? 'Stable in all settled states' : 'Incomplete baseline coverage');
    const groupContext = (item.temporal_roles || []).join(', ');
    addDatabaseCell(row, Number(item.relationship_count || 0) + ' relationship(s)' +
      ((item.group_ids || []).length ? ' · ' + item.group_ids.length + ' group(s)' : '') +
      (groupContext ? ' · ' + groupContext : ''));
    addDatabaseCell(row, item.reason || 'Evidence summary unavailable');
    body.appendChild(row);
  }
  setText('signal-attribution-count',
    attributions.length.toLocaleString() + ' candidate signal(s) assessed');
}

function renderVehicleBehaviour(hypotheses) {
  const body = $('vehicle-behaviour-rows');
  if (!body) return;
  body.replaceChildren();
  if (!hypotheses || hypotheses.length === 0) {
    showDatabaseTableMessage('vehicle-behaviour-rows', 6,
      'No combined behaviour hypotheses are available yet. Complete the baseline and controlled observations, then run signal analysis.');
    setText('vehicle-behaviour-count', 'No hypotheses available');
    return;
  }
  const labels = {
    strong_action_associated_signal: 'Strong action-associated signal',
    event_specific_signal_candidate: 'Event-specific signal candidate',
    possible_downstream_or_status_response: 'Possible downstream / status response',
    shared_event_participant: 'Shared event participant',
    multi_event_or_shared_system_signal: 'Multi-event / shared-system signal',
    repeatable_event_associated_signal: 'Repeatable event-associated signal',
    single_session_state_candidate: 'Single-session state candidate',
    inconsistent_state_mapping: 'Conflicting state mappings',
    background_confounded: 'Background-confounded signal',
    insufficient_evidence: 'Insufficient evidence',
    unresolved_signal_candidate: 'Unresolved signal candidate'
  };
  for (const item of hypotheses) {
    const row = document.createElement('tr');
    addDatabaseCell(row, item.can_id + ' · bit ' + item.start_bit + ' · ' + item.bit_length + '-bit');
    addDatabaseCell(row, labels[item.classification] || item.classification);
    addDatabaseCell(row, (item.evidence_tier || 'insufficient').toUpperCase() +
      ' · ' + Number(item.supporting_sessions || 0) + ' session(s)');
    addDatabaseCell(row, (item.protocols || []).join(' · ') || '—');
    addDatabaseCell(row, (item.evidence_flags || []).join(' · ') || '—');
    addDatabaseCell(row, item.reason || 'No explanation available');
    body.appendChild(row);
  }
  setText('vehicle-behaviour-count', hypotheses.length.toLocaleString() + ' candidate(s) assessed');
}

async function refreshSignalContext() {
  const body = $('signal-context-rows');
  try {
    const response = await fetch('/api/analysis/signal-context', {cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Signal context API failed');
    const observations = data.observations || [];
    const relationships = data.relationships || [];
    const groups = data.groups || [];
    const attributions = data.event_attributions || [];
    validationAttributions = new Map(attributions.map(item => [Number(item.candidate_id), item]));
    const stateInterpretations = data.state_interpretations || [];
    renderSignalActivityList();
    renderVehicleBehaviour(data.vehicle_behaviour || []);
    renderSignalStateInterpretations(stateInterpretations);
    renderSignalEventAttributions(attributions);
    renderVehicleFunctionCards(observations, attributions, stateInterpretations);
    renderSignalGroups(groups);
    renderSignalRelationships(relationships);
    body.replaceChildren();
    if (observations.length === 0) {
      showDatabaseTableMessage('signal-context-rows', 13,
        'No contextual observations yet. Run signal analysis after the baseline has been saved.');
      setText('signal-context-count', 'No context observations');
      return;
    }
    for (const item of observations) {
      const row = document.createElement('tr');
      addDatabaseCell(row, item.can_id + ' · ' + item.format);
      addDatabaseCell(row, 'Byte ' + Math.floor(item.start_bit / 8) +
        ' · ' + item.bit_length + '-bit · ' + item.byte_order);
      addDatabaseCell(row, item.context_type === 'baseline' ? 'Baseline reference' : 'Training observation');
      addDatabaseCell(row, item.reference_state);
      addDatabaseCell(row, item.phase_key);
      addDatabaseCell(row, Number(item.sample_count || 0).toLocaleString());
      addDatabaseCell(row, (Number(item.change_rate || 0) * 100).toFixed(1) + '%');
      addDatabaseCell(row, Number(item.baseline_unique_values || 0).toLocaleString());
      addDatabaseCell(row, Number(item.test_unique_values || 0).toLocaleString());
      addDatabaseCell(row, item.context_type === 'training'
        ? Number(item.new_values || 0).toLocaleString() + ' new · ' +
          Number(item.shared_values || 0).toLocaleString() + ' shared'
        : '—');
      addDatabaseCell(row, item.context_type === 'training'
        ? Number(item.supporting_sessions || 0).toLocaleString()
        : '—');
      addDatabaseCell(row, item.periodic_classification || '—');
      addDatabaseCell(row, Number(item.estimated_cycle_seconds || 0) > 0
        ? Number(item.estimated_cycle_seconds).toFixed(2) + ' s'
        : '—');
      body.appendChild(row);
    }
    setText('signal-context-count',
      observations.length.toLocaleString() + ' contextual observations');
  } catch (error) {
    showDatabaseTableMessage('signal-context-rows', 13,
      'Signal context unavailable: ' + error.message);
    setText('signal-context-count', 'Unavailable');
  }
}

async function startSignalAnalysis() {
  $('analysis-start-button').disabled = true;
  setText('analysis-control-message', 'Starting analysis…');
  try {
    const response = await fetch('/api/analysis/start', {
      method: 'POST',
      cache: 'no-store'
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'Could not start analysis');
    setText('analysis-control-message', 'Analysis run #' + result.run_id + ' has started.');
    await refreshSignalAnalysis();
  } catch (error) {
    setText('analysis-control-message', 'Could not start analysis: ' + error.message);
    $('analysis-start-button').disabled = false;
  }
}

function renderDiscoveredMessages() {
  const filter = ($('discovery-filter').value || '').trim().toLowerCase();
  const filtered = discoveredMessages.filter(message => {
    const searchable = [
      message.can_id,
      message.network_name,
      message.interface,
      message.format,
      message.description
    ].join(' ').toLowerCase();
    return searchable.includes(filter);
  });

  const body = $('discovery-message-rows');

  if (filtered.length === 0) {
    showDatabaseTableMessage(
      'discovery-message-rows',
      8,
      discoveredMessages.length === 0
        ? 'No CAN messages discovered yet. The automatic receiver will build the catalogue as frames arrive.'
        : 'No messages match this filter.'
    );
  } else {
    body.replaceChildren();

    for (const message of filtered) {
      const row = document.createElement('tr');
      const dlc = (message.dlc_stats || [])
        .map(item => item.dlc + ': ' + Number(item.frame_count).toLocaleString())
        .join(' · ');
      const interpretation = message.description || 'No interpretation recorded';

      addDatabaseCell(row, [message.network_name, message.interface]
        .filter(Boolean).join(' / '));
      addDatabaseCell(row, message.can_id);
      addDatabaseCell(row, message.format);
      addDatabaseCell(row, Number(message.total_frames || 0).toLocaleString());
      addDatabaseCell(row, formatDatabaseTime(message.first_seen));
      addDatabaseCell(row, formatDatabaseTime(message.last_seen));
      addDatabaseCell(row, dlc || '—');
      addDatabaseCell(row, interpretation);
      body.appendChild(row);
    }
  }

  setText(
    'discovery-result-count',
    'Showing ' + filtered.length + ' of ' + discoveredMessages.length + ' messages'
  );
}

async function refreshDiscoveries() {
  try {
    await refreshSignalAnalysis();
    await refreshSignalContext();
    const response = await fetch('/api/discoveries/messages', {cache:'no-store'});
    if (!response.ok) throw new Error('Discoveries API returned HTTP ' + response.status);

    const data = await response.json();
    discoveredMessages = data.messages || [];

    const signalCount = discoveredMessages.reduce(
      (total, message) => total + Number(message.signal_count || 0), 0
    );

    setText('discovery-message-count', discoveredMessages.length.toLocaleString());
    setText('discovery-signal-count', signalCount.toLocaleString());
    renderDiscoveredMessages();
  } catch (error) {
    setText('discovery-result-count', 'Unable to load discoveries');
    showDatabaseTableMessage(
      'discovery-message-rows',
      8,
      'Discoveries error: ' + error.message
    );
  }
}

$('discovery-filter').addEventListener('input', renderDiscoveredMessages);

$('training-protocol-select').addEventListener('change', refreshTrainingProtocolPreview);

/* Guided training */

// Keep the active exercise outside the normal page layout so it can take
// over the screen without being clipped by the training panel.
$('training-overlay-content').appendChild($('training-active-panel'));

let trainingSession = null;
let vehicleBaselineRecorded = false;
let trainingRequestRunning = false;

function setTrainingMessage(message, type = '') {
  const element = $('training-message');
  element.textContent = message;
  element.className = 'control-message' + (type ? ' ' + type : '');
}

async function refreshTrainingProtocolPreview() {
  const key = $('training-protocol-select').value;
  const title = $('training-preview-title');
  const description = $('training-preview-description');
  const phases = $('training-preview-phases');
  title.textContent = 'Loading exercise instructions…';
  description.textContent = '';
  phases.replaceChildren();
  try {
    const response = await fetch('/api/training/protocol?key=' + encodeURIComponent(key), {cache:'no-store'});
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'Unable to load exercise');
    title.textContent = result.title;
    description.textContent = result.description;
    for (const phase of result.phases || []) {
      const item = document.createElement('li');
      const label = document.createElement('strong');
      label.textContent = phase.label + ': ';
      const instruction = document.createElement('span');
      instruction.textContent = phase.instruction;
      item.append(label, instruction);
      phases.appendChild(item);
    }
  } catch (error) {
    title.textContent = 'Exercise instructions unavailable';
    description.textContent = error.message;
  }
}

function renderTrainingResults(session) {
  const body = $('training-phase-result-rows');
  body.replaceChildren();
  if (!session || !Array.isArray(session.phases)) {
    setText('training-results-heading', 'Training session evidence');
    setText('training-results-status', 'Awaiting first session');
    setText('training-result-frames', '0');
    setText('training-result-ids', '0');
    setText('training-result-source', 'No capture recorded yet');
    showDatabaseTableMessage('training-phase-result-rows', 4,
      'No training sessions recorded yet. Results will appear here after the first exercise.');
    return;
  }
  setText('training-results-heading', 'Session #' + session.id + ' · ' + (session.title || session.protocol));
  setText('training-results-status', session.status);
  setText('training-result-frames', Number(session.frames_saved || 0).toLocaleString());
  setText('training-result-ids', Number(session.distinct_can_ids || 0).toLocaleString());
  const bitrate = Number(session.bitrate || 0);
  setText('training-result-source',
    'HS-CAN · ' + (session.interface || 'can0') + ' · ' +
    (bitrate ? (bitrate / 1000) + ' kbit/s' : 'bitrate unknown') + ' · receive-only');

  for (const phase of session.phases) {
    const row = document.createElement('tr');
    addDatabaseCell(row, phase.label);
    addDatabaseCell(row, Number(phase.frames_saved || 0).toLocaleString());
    addDatabaseCell(row, Number(phase.distinct_can_ids || 0).toLocaleString());
    const activity = (phase.messages || []).map(message =>
      message.can_id + ': ' + Number(message.frames_saved || 0).toLocaleString() +
      ' frames / ' + Number(message.distinct_payloads || 0).toLocaleString() + ' payloads'
    ).join(' · ');
    addDatabaseCell(row, activity || 'No CAN IDs observed');
    body.appendChild(row);
  }
}


async function loadBaselineComparisons() {
  const status = $('baseline-comparison-status');
  const results = $('baseline-comparison-results');
  const button = document.querySelector('#training-session-details button[onclick="loadBaselineComparisons()"]');
  if (button) button.disabled = true;
  status.textContent = 'Comparing saved training phases with the vehicle baseline…';
  results.replaceChildren();
  try {
    const response = await fetch('/api/analysis/baseline', {cache:'no-store'});
    const report = await response.json();
    if (!response.ok) throw new Error(report.error || 'Comparison failed');
    if (!report.baseline) {
      status.textContent = 'No saved vehicle baseline is available.';
      return;
    }
    status.textContent = 'Baseline #' + report.baseline.id + ' · ' +
      Number(report.baseline.frame_count || 0).toLocaleString() + ' frames · ' +
      Number(report.baseline.distinct_can_ids || 0).toLocaleString() + ' CAN IDs. ' +
      (report.sessions || []).length + ' training sessions examined.';
    const note = document.createElement('p');
    note.className = 'metric-note';
    note.textContent = report.note || 'Baseline comparisons are observational only.';
    results.appendChild(note);

    const statusText = {
      matched: 'Compared with ' ,
      unknown_ignition_state: 'Not compared · ignition state unknown',
      capture_mismatch: 'Not compared · capture settings differ',
      reference_phase_unavailable: 'Not compared · baseline state unavailable',
      no_test_frames: 'No frames recorded in this phase'
    };
    for (const session of report.sessions || []) {
      const sessionDetails = document.createElement('details');
      sessionDetails.style.marginTop = '10px';
      const sessionSummary = document.createElement('summary');
      sessionSummary.style.cursor = 'pointer';
      sessionSummary.style.padding = '8px 0';
      sessionSummary.style.fontWeight = '600';
      sessionSummary.textContent = 'Session #' + session.id + ' · ' + session.protocol + ' · ' + session.status;
      sessionDetails.appendChild(sessionSummary);

      for (const phase of session.phases || []) {
        const phaseDetails = document.createElement('details');
        phaseDetails.style.margin = '6px 0 6px 12px';
        const phaseSummary = document.createElement('summary');
        phaseSummary.style.cursor = 'pointer';
        phaseSummary.style.padding = '6px 0';
        const stateText = phase.reference_state ? ' · ' + phase.reference_state.replaceAll('_', ' ') : '';
        const explanation = phase.comparison_status === 'matched'
          ? statusText.matched + stateText
          : statusText[phase.comparison_status] || phase.comparison_status;
        phaseSummary.textContent = phase.label + ' · ' + explanation;
        phaseDetails.appendChild(phaseSummary);

        if (phase.messages && phase.messages.length) {
          const tableWrap = document.createElement('div');
          tableWrap.style.overflowX = 'auto';
          const table = document.createElement('table');
          table.style.cssText = 'width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:12px';
          const head = document.createElement('tr');
          for (const label of ['CAN ID', 'Seen in test', 'Seen in baseline', 'Test frames/s', 'Baseline frames/s', 'Payloads shared / new']) {
            const cell = document.createElement('th');
            cell.style.cssText = 'padding:7px;border-bottom:1px solid var(--line)';
            cell.textContent = label;
            head.appendChild(cell);
          }
          const thead = document.createElement('thead');
          thead.appendChild(head);
          table.appendChild(thead);
          const tbody = document.createElement('tbody');
          for (const message of phase.messages) {
            const row = document.createElement('tr');
            const values = [
              message.can_id + (message.format === 'Extended' ? ' · ext' : ''),
              message.test_seen ? 'Yes · ' + Number(message.test_frames).toLocaleString() : 'No',
              message.reference_seen ? 'Yes · ' + Number(message.reference_frames).toLocaleString() : 'No',
              message.test_seen ? Number(message.test_frames_per_second).toFixed(1) : '—',
              message.reference_seen ? Number(message.reference_frames_per_second).toFixed(1) : '—',
              phase.comparison_status === 'matched'
                ? Number(message.shared_payloads) + ' / ' + Number(message.new_payloads)
                : 'Not compared'
            ];
            for (const value of values) {
              const cell = document.createElement('td');
              cell.style.cssText = 'padding:7px;border-bottom:1px solid #30434f66';
              cell.textContent = String(value);
              row.appendChild(cell);
            }
            tbody.appendChild(row);
          }
          table.appendChild(tbody);
          tableWrap.appendChild(table);
          phaseDetails.appendChild(tableWrap);
        } else {
          const empty = document.createElement('p');
          empty.className = 'metric-note';
          empty.textContent = 'No message-level comparison available for this phase.';
          phaseDetails.appendChild(empty);
        }
        sessionDetails.appendChild(phaseDetails);
      }
      results.appendChild(sessionDetails);
    }
    if (!(report.sessions || []).length) {
      const empty = document.createElement('p');
      empty.className = 'metric-note';
      empty.textContent = 'No previous training sessions are available to compare. Future sessions will appear here.';
      results.appendChild(empty);
    }
  } catch (error) {
    status.textContent = 'Baseline comparison unavailable: ' + error.message;
  } finally {
    if (button) button.disabled = false;
  }
}

function renderTrainingVisual(protocol, phaseKey) {
  const key = String(phaseKey || '');
  const isReturn = key.includes('_return');
  const isObserve = key.includes('_observed') || key.includes('_returned');
  const isBaseline = key.includes('_baseline');
  let art = '', caption = '';

  if (protocol === 'ignition' || protocol === 'vehicle_baseline') {
    const ignitionCaptions = {
      baseline_position_0_initial:'Ignition position 0 · initial baseline',
      baseline_to_position_1:'Turn key to position I',
      baseline_position_1_settled:'Ignition position I · settled',
      baseline_to_position_2:'Turn key to position II',
      baseline_position_2_settled:'Ignition position II · settled',
      baseline_return_to_position_1:'Return key to position I',
      baseline_position_1_transition:'Position II → I · transition and residual',
      baseline_position_1_settled_return:'Ignition position I · settled return',
      baseline_return_to_position_0:'Return key to position 0',
      baseline_position_0_returned:'Ignition position 0 · returned',
      ignition_position_0_baseline:'Ignition position 0 · baseline',
      ignition_to_position_1:'Turn key to position I',
      ignition_position_1:'Ignition position I · settled',
      ignition_to_position_2:'Turn key to position II',
      ignition_position_2:'Ignition position II · settled',
      ignition_return_to_position_1:'Return key to position I',
      ignition_position_1_transition:'Position II → I · transition',
      ignition_position_1_settled:'Position I · settled',
      ignition_return_to_position_0:'Return key to position 0',
      ignition_position_0_returned:'Position 0 · returned'
    };
    caption = ignitionCaptions[key] || 'Ignition position';
    art = '<circle class="visual-line" cx="160" cy="75" r="42"/><path class="visual-line" d="M160 33v15m0 54v15M118 75h15m54 0h15"/><path class="visual-line visual-active" d="M160 75l26-19"/><circle class="visual-active" cx="160" cy="75" r="7"/><path class="visual-line" d="M82 132h156"/>';
  } else if (protocol === 'brake' || protocol === 'accelerator') {
    const brake = protocol === 'brake';
    caption = isBaseline ? (brake ? 'Brake released' : 'Accelerator released') : brake ? (isReturn ? 'Release brake pedal' : 'Press brake pedal') : (isReturn ? 'Release accelerator' : 'Press accelerator');
    art = '<path class="visual-line" d="M92 34v82m0-1h176"/><path class="visual-line" d="M126 48l-9 70h48l-9-70z"/><path class="visual-line" d="M196 48l-9 70h48l-9-70z"/>' +
      (brake ? '<path class="visual-active" d="M126 48l-9 70h48l-9-70z"/>' : '<path class="visual-active" d="M196 48l-9 70h48l-9-70z"/>') +
      '<path class="visual-line" d="M110 132h150"/>';
  } else if (protocol === 'hazards') {
    caption = isBaseline ? 'Hazards OFF' : isReturn ? 'Switch hazards OFF' : isObserve ? 'Observe hazard flashing' : 'Switch hazards ON';
    art = '<path class="visual-line" d="M160 25 242 130H78z"/><path class="visual-active" d="M160 53 217 122H103z"/><path d="M160 76v23" stroke="#10232b" stroke-width="8" stroke-linecap="round"/><circle cx="160" cy="111" r="4" fill="#10232b"/>';
  } else if (protocol.includes('window')) {
    const protocolDown = protocol.includes('_down');
    const down = isBaseline ? false : isReturn ? !protocolDown : protocolDown;
    const up = !down;
    caption = isBaseline ? 'Window partly open' : (protocol.includes('passenger') ? 'Passenger window' : 'Driver window') + ' · ' + (up ? 'move up' : 'move down');
    art = '<path class="visual-line" d="M82 119V62l34-25h88l34 25v57z"/><path class="visual-line" d="M116 37v82m88-82v82"/><path d="M121 42h78v72h-78z" fill="#65d6bd" opacity=".22"/>' +
      (up ? '<path class="visual-line visual-active" d="M160 112V48m-18 18 18-18 18 18"/>' : '<path class="visual-line visual-active" d="M160 48v64m-18-18 18 18 18-18"/>') +
      '<path class="visual-line" d="M68 130h184"/>';
  } else if (protocol.endsWith('_door')) {
    const door = protocol === 'driver_door' ? 'Driver door' : protocol === 'passenger_door' ? 'Passenger door' : 'Sliding door';
    const open = !isBaseline && !isReturn;
    caption = isBaseline || isReturn ? door + ' closed' : door + ' open';
    art = '<path class="visual-line" d="M72 116h176V62l-26-24H98L72 62z"/><path class="visual-line" d="M111 39v77m97-77v77"/>' +
      (open ? '<path class="visual-active" d="M111 42l-35 23v49h35z"/>' : '<path class="visual-active" d="M112 43h95v70h-95z" opacity=".55"/>') +
      '<path class="visual-line" d="M62 130h196"/>';
  } else if (protocol.includes('lock')) {
    const locked = !isBaseline && !isReturn;
    caption = protocol === 'lock_button' ? 'Press LOCK' : protocol === 'unlock_button' ? 'Press UNLOCK' : locked ? 'Doors locked' : 'Doors unlocked';
    art = '<rect class="visual-line" x="100" y="68" width="120" height="70" rx="12"/>' +
      (locked ? '<path class="visual-line visual-active" d="M125 68V51a35 35 0 0 1 70 0v17"/>' : '<path class="visual-line visual-active" d="M125 68V51a35 35 0 0 1 62-22"/>' ) +
      '<circle class="visual-active" cx="160" cy="100" r="8"/>';
  } else if (protocol.startsWith('infotainment_')) {
    const direction = protocol.replace('infotainment_', '').toUpperCase();
    caption = 'Infotainment · ' + direction;
    const arrows = {
      LEFT:'M105 80h110m-42-34-34 34 34 34',
      RIGHT:'M105 80h110m-42-34 34 34-34 34',
      UP:'M160 125V35m-34 34 34-34 34 34',
      DOWN:'M160 35v90m-34-34 34 34 34-34',
      OK:'M125 80h70m-35-35v70'
    };
    art = '<rect class="visual-line" x="90" y="28" width="140" height="104" rx="14"/><path class="visual-line visual-active" d="' + (arrows[direction] || arrows.OK) + '"/>';
  } else if (protocol.startsWith('speed_limiter') || protocol.startsWith('cruise_')) {
    caption = protocol.startsWith('speed_limiter') ? 'Speed limiter control' : 'Cruise control';
    art = '<circle class="visual-line" cx="160" cy="83" r="54"/><path class="visual-line" d="M122 104a44 44 0 0 1 76 0"/><path class="visual-line visual-active" d="M160 83l29-28"/><circle class="visual-active" cx="160" cy="83" r="7"/><rect class="visual-line" x="132" y="119" width="56" height="20" rx="6"/>';
  } else if (protocol.startsWith('gear_')) {
    const gear = protocol === 'gear_reverse' ? 'R' : protocol.replace('gear_','');
    caption = isBaseline || isReturn ? 'Gearbox in neutral' : isObserve ? 'Hold ' + gear + ' gear' : 'Select ' + gear + ' gear';
    const positions = {'1':[125,48],'2':[125,108],'3':[160,48],'4':[160,108],'5':[195,48],'6':[195,108],'R':[230,48]};
    const p = (isBaseline || isReturn) ? [160,78] : (positions[gear] || [160,78]);
    art = '<rect class="visual-line" x="95" y="25" width="130" height="110" rx="12"/><path class="visual-line" d="M125 40v80m35-80v80m35-80v80M125 80h70"/><circle class="visual-active" cx="'+p[0]+'" cy="'+p[1]+'" r="12"/><path class="visual-line" d="M160 80l'+(p[0]-160)+' '+(p[1]-80)+'" stroke-width="7"/><text class="visual-caption" x="65" y="53">R</text><text class="visual-caption" x="65" y="84">N</text><text class="visual-caption" x="65" y="115">1–6</text>';
  } else {
    caption = 'Vehicle control';
    art = '<circle class="visual-line" cx="160" cy="80" r="48"/><path class="visual-line visual-active" d="M135 80h50m-25-25v50"/>';
  }

  const safeCaption = caption.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
  const target = $('training-phase-visual');
  if (target) {
    target.innerHTML = '<svg viewBox="0 0 320 160" role="presentation" aria-hidden="true"><g>' + art + '</g><text class="visual-caption" x="160" y="153" text-anchor="middle">' + safeCaption + '</text></svg>';
    target.setAttribute('aria-label', caption);
  }
}

async function refreshTraining() {
  try {
    const response = await fetch('/api/training/status', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const result = await response.json();
    trainingSession = result.session || null;
    vehicleBaselineRecorded = result.baseline_recorded === true;
    const protocolSelect = $('training-protocol-select');
    for (const option of protocolSelect.options) {
      if (option.value) option.disabled = option.value !== 'vehicle_baseline' && (!vehicleBaselineRecorded || option.value.startsWith('gear_'));
    }
    if (!vehicleBaselineRecorded && protocolSelect.value !== 'vehicle_baseline') {
      protocolSelect.value = 'vehicle_baseline';
      refreshTrainingProtocolPreview();
    }
    renderTrainingResults(trainingSession);
    const active = trainingSession && trainingSession.status === 'running';
    $('training-start-panel').hidden = !!active;
    $('training-active-panel').hidden = !active;
    $('training-overlay').hidden = !active;
    document.body.classList.toggle('training-open', !!active);
    const ready = selectedCaptureMode === 'VAN' && selectedCaptureAvailable && captureIsRunning;
    setText('training-readiness', selectedCaptureMode !== 'VAN' ? 'VAN mode required' :
      !selectedCaptureAvailable ? 'CANable unavailable' :
      !captureIsRunning ? 'Waiting for automatic receiver' :
      !vehicleBaselineRecorded ? 'Baseline required · start here' : 'Receiver ready · baseline saved');
    const baselineAllowsStart = vehicleBaselineRecorded || protocolSelect.value === 'vehicle_baseline';
    $('training-start-button').disabled = !ready || !baselineAllowsStart || trainingRequestRunning || !!active;
    if (active && trainingSession.phase) {
      const phase = trainingSession.phase;
      trainingPhaseClock = {
        key: trainingSession.id + ':' + phase.sequence,
        remainingMilliseconds: Math.max(0, Number(phase.remaining_milliseconds || 0)),
        receivedAt: performance.now()
      };
      const index = Number(trainingSession.phase_index || phase.sequence || 1);
      const count = Number(trainingSession.phase_count || 9);
      const match = String(phase.key || '').match(/_repeat_(\d+)/);
      const actionProgress = match ? ' · repetition ' + match[1] + ' of 2' : '';
      setText('training-progress', 'Step ' + index + ' of ' + count + actionProgress);
      setText('training-session-label', 'Session #' + trainingSession.id);
      $('training-progress-bar').style.width = ((index / count) * 100) + '%';
      renderTrainingVisual(trainingSession.protocol, phase.key);
      setText('training-phase-title', phase.label);
      setText('training-phase-instruction', phase.instruction);
      const isObservation = phase.kind === 'observe';
      setText('training-phase-started', isObservation
        ? 'RECORDING · ' + phase.duration_seconds + ' seconds'
        : 'ACTION · ' + phase.duration_seconds + ' seconds');
      $('training-countdown').textContent = '';
      $('training-next-button').hidden = true;
      $('training-abort-button').textContent = 'Stop test';
      $('training-next-button').disabled = true;
      $('training-abort-button').disabled = trainingRequestRunning;
      $('training-message').hidden = true;
    } else {
      $('training-message').hidden = false;
      trainingPhaseClock = null;
      if (trainingSession) {
      const summary = 'Last session #' + trainingSession.id + ' · ' + trainingSession.title + ' · ' + trainingSession.status;
      setTrainingMessage(trainingSession.error ? summary + ' · ' + trainingSession.error : summary,
        trainingSession.status === 'completed' ? 'success' : '');
    } else {
      setTrainingMessage(ready ? 'Ready to start a controlled training exercise.' :
        'Guided training requires verified VAN mode and the automatic HS-CAN receiver to be running.');
      }
    }
  } catch (error) {
    setTrainingMessage('Unable to load guided training status: ' + error.message, 'error');
    $('training-start-button').disabled = true;
  }
}

async function trainingPost(path, payload, successMessage) {
  if (trainingRequestRunning) return;
  trainingRequestRunning = true;
  $('training-start-button').disabled = true;
  $('training-next-button').disabled = true;
  $('training-abort-button').disabled = true;
  setTrainingMessage('Recording training action…');
  try {
    const response = await fetch(path, {
      method:'POST', cache:'no-store',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify(payload)
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'Training request failed');
    trainingSession = result.session || trainingSession;
    setTrainingMessage(successMessage, 'success');
    // Update the next prompt immediately so its countdown is not hidden
    // behind unrelated dashboard refresh requests.
    await refreshTraining();
  } catch (error) {
    setTrainingMessage('Training action failed: ' + error.message, 'error');
    await refreshTraining();
  } finally {
    trainingRequestRunning = false;
    await refreshTraining();
  }
}

function startTraining() {
  const protocol = $('training-protocol-select').value;
  trainingAutoAdvanceKey = '';
  trainingPost('/api/training/start', {protocol},
    'Training started. Follow the countdowns; the exercise now runs automatically.');
}

let trainingAutoAdvanceKey = '';
let trainingPhaseClock = null;
function tickTrainingCountdown() {
  if (!trainingSession || trainingSession.status !== 'running' || !trainingSession.phase || trainingRequestRunning) return;
  const phase = trainingSession.phase;
  if (!phase.duration_seconds || !trainingPhaseClock) return;
  const key = trainingSession.id + ':' + phase.sequence;
  if (trainingPhaseClock.key !== key) return;
  const elapsed = performance.now() - trainingPhaseClock.receivedAt;
  const remaining = Math.max(0, Math.ceil((trainingPhaseClock.remainingMilliseconds - elapsed) / 1000));
  setText('training-countdown', remaining > 0 ? remaining : 'Moving on…');
  if (remaining === 0 && trainingAutoAdvanceKey !== key) {
    trainingAutoAdvanceKey = key;
    advanceTraining();
  }
}

function advanceTraining() {
  if (!trainingSession) return;
  const sessionID = trainingSession.id;
  if (Number(trainingSession.phase_index) >= Number(trainingSession.phase_count)) {
    const completionMessage = trainingSession.protocol === 'vehicle_baseline'
      ? 'Vehicle baseline completed and saved. All other tests are now unlocked.'
      : 'Training completed. Raw CAN evidence and phase labels have been saved.';
    trainingPost('/api/training/finish', {session_id:sessionID}, completionMessage);
  } else {
    trainingPost('/api/training/advance', {session_id:sessionID},
      'Phase recorded. The next countdown is starting.');
  }
}

function abortTraining() {
  if (!trainingSession || !confirm('Abandon this training session? The captured frames will be retained, but the session will be labelled as aborted.')) return;
  trainingPost('/api/training/finish', {session_id:trainingSession.id,aborted:true},
    'Training abandoned. Captured frames have been retained.');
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

    if (button.dataset.view === 'monitor') {
      refreshCapture();
    }
    if (button.dataset.view === "database") {
      refreshDatabase();
    }

    if (button.dataset.view === "discoveries") {
      refreshDiscoveries();
    }
      refreshManualDiscoveries().catch(error=>setText('manual-discovery-count','Unavailable: '+error.message));
    if (button.dataset.view === "signal-activity") {
      refreshSignalContext().then(()=>renderSignalActivityList());
      refreshManualSessions().then(()=>{if(manualSelectedSessionID)loadManualActivity();}).catch(error=>setText('manual-session-status','Could not load sessions: '+error.message));
refreshManualNoise().catch(error=>setText('manual-noise-list','Could not load exclusions: '+error.message));
refreshManualDiscoveries().catch(error=>setText('manual-session-status','Could not load discoveries: '+error.message));
refreshLiveValidation(true);
      }
    if (button.dataset.view === "training") {
      refreshTraining();
    }
  });
});

refresh();
refreshCAN();
refreshCapture();
refreshTraining();
refreshTrainingProtocolPreview();

setInterval(refresh, 3000);
setInterval(refreshCAN, 3000);
setInterval(refreshCapture, 1500);
setInterval(tickTrainingCountdown, 250);

setInterval(() => {
  if (!$("database").hidden) refreshDatabase();
  if (!$("discoveries").hidden) refreshDiscoveries();
  if (!$("training").hidden) refreshTraining();
}, 10000);

function selectedValidationCandidate() {
  const id = Number($('validation-candidate-select')?.value || 0);
  return validationCandidates.find(item => Number(item.candidate_id) === id) || null;
}

function loadValidationCandidateSettings(candidate) {
  if (!candidate) return;
  $('validation-label').value = candidate.locked_label || '';
  const binaryOption = $('validation-display-type').querySelector('option[value="binary"]');
  const multistateOption = $('validation-display-type').querySelector('option[value="multistate"]');
  binaryOption.disabled = candidate.bit_length !== 1;
  multistateOption.disabled = candidate.bit_length < 2;
  $('validation-display-type').value = candidate.display_type ||
    (candidate.bit_length === 1 ? 'binary' : candidate.unique_values > 8 ? 'position' : 'multistate');
  $('validation-minimum').value = candidate.display_minimum ?? candidate.minimum_value ?? 0;
  $('validation-maximum').value = candidate.display_maximum ?? candidate.maximum_value ?? 1;
  $('validation-unit').value = candidate.unit || '';
  $('validation-unlock-button').disabled = !candidate.locked_label;
  $('validation-lock-button').disabled = false;
  $('validation-lock-button').textContent = candidate.locked_label ? 'Update confirmation lock' : 'Confirm and lock interpretation';
  renderValidationIndicator();
}

function renderValidationIndicator() {
  const candidate = selectedValidationCandidate();
  if (!candidate) {
    setText('validation-signal-title','Select a candidate');
    setText('validation-current-value','—');
    $('validation-binary-view').hidden = true;
    $('validation-position-view').hidden = true;
    $('validation-multistate-view').hidden = true;
    $('validation-lock-button').disabled = true;
    $('validation-unlock-button').disabled = true;
    return;
  }
  const id = Number(candidate.candidate_id);
  const live = validationValues.get(id);
  const displayType = $('validation-display-type').value;
  const value = live && Number.isFinite(live.receivedAt) && performance.now()-live.receivedAt<=3000 ? Number(live.value) : null;
  setText('validation-signal-title',candidate.can_id + ' · bit ' + candidate.start_bit + ' · ' + candidate.bit_length + '-bit');
  setText('validation-current-value',value === null ? 'No live value' : String(value) + (candidate.unit || ''));
  $('validation-binary-view').hidden = displayType !== 'binary';
  $('validation-position-view').hidden = displayType !== 'position';
  $('validation-multistate-view').hidden = displayType !== 'multistate';
  if (displayType === 'binary') {
    const active = value !== null && value !== 0;
    $('validation-binary-square').classList.toggle('active',active);
    setText('validation-binary-label',value === null ? 'Waiting for a decoded value' : active ? 'ACTIVE · 1' : 'INACTIVE · 0');
  } else if (displayType === 'position') {
    const minimum = Number($('validation-minimum').value);
    const maximum = Number($('validation-maximum').value);
    const validRange = Number.isFinite(minimum) && Number.isFinite(maximum) && maximum > minimum;
    const percent = value === null || !validRange ? null : Math.max(0,Math.min(100,(value-minimum)/(maximum-minimum)*100));
    $('validation-position-fill').style.width = percent === null ? '0%' : percent.toFixed(1) + '%';
    setText('validation-position-min',String(Number.isFinite(minimum)?minimum:0));
    setText('validation-position-max',String(Number.isFinite(maximum)?maximum:100));
    setText('validation-position-percent',percent === null ? 'Set a valid range' : percent.toFixed(1) + '%');
  } else {
    setText('validation-state-current',value === null ? 'Waiting for a decoded value' : 'STATE ' + value);
    const history = validationSeenStates.get(id) || new Set();
    const target = $('validation-state-history');
    target.replaceChildren();
    [...history].sort((a,b)=>a-b).forEach(state => {
      const chip=document.createElement('span'); chip.className='validation-state-chip'; chip.textContent='Observed '+state; target.appendChild(chip);
    });
  }
  setText('validation-live-detail',live
    ? 'Frame ' + live.frame_id + ' · ' + live.timestamp + (candidate.locked_label ? ' · User-confirmed interpretation is locked' : '')
    : 'No matching frame has been received in this browser session. Start passive capture to see live values.');
  $('validation-lock-button').disabled = false;
  $('validation-unlock-button').disabled = !candidate.locked_label;
}

async function refreshLiveValidation(reset = false) {
  if (validationPollInFlight) return;
  validationPollInFlight = true;
  try {
    if (reset) {
      validationCursor = 0;
      validationRunID = 0;
      validationValues.clear();
      validationSeenStates.clear();
      validationActivity.clear();
      showHiddenSignals = false;
      validationObservedInWindow.clear();
      validationActivityWindowStarted = false;
      validationActivityWindowActive = false;
      validationActivityWindowStartFrameID = 0;
      validationInitialised = false;
    }
    const response = await fetch('/api/validation/live?after_id=' + validationCursor + '&run_id=' + validationRunID,{cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Live validation endpoint failed');
    if (Array.isArray(data.candidates)) {
      const nextRunID = Number(data.analysis_run_id || 0);
      if (validationRunID && nextRunID !== validationRunID) {
        validationValues.clear();
        validationSeenStates.clear();
        validationActivity.clear();

        validationObservedInWindow.clear();
        validationActivityWindowStarted = false;
        validationActivityWindowActive = false;
        validationActivityWindowStartFrameID = 0;
      }
      validationCandidates = data.candidates;
      const select = $('validation-candidate-select');
      const previous = select.value;
      select.replaceChildren();
      validationCandidates.forEach(candidate => {
        const option=document.createElement('option');
        option.value=String(candidate.candidate_id);
        option.textContent=candidate.can_id+' · bit '+candidate.start_bit+' · '+candidate.bit_length+'-bit · '+candidate.unique_values+' value(s)';
        select.appendChild(option);
      });
      if (previous && validationCandidates.some(item=>String(item.candidate_id)===previous)) select.value=previous;
      else if (validationCandidates.length) select.value=String(validationCandidates[0].candidate_id);
      validationRunID = Number(data.analysis_run_id || 0);
      validationInitialised = true;
      loadValidationCandidateSettings(selectedValidationCandidate());
      setText('validation-live-status',validationCandidates.length.toLocaleString()+' candidates · passive monitor');
      renderSignalActivityList();
    }
    for (const update of (data.updates || [])) {
      const id=Number(update.candidate_id);
      const previous=validationValues.get(id);
      if (validationActivityWindowActive && Number(update.frame_id)>validationActivityWindowStartFrameID) {
        validationObservedInWindow.set(id,{frame_id:Number(update.frame_id),timestamp:update.timestamp});
        if (previous && Number(previous.value)!==Number(update.value)) {
          validationActivity.set(id,{frame_id:Number(update.frame_id),timestamp:update.timestamp});
        }
      }
      validationValues.set(id,{...update,receivedAt:performance.now()});
      if (!validationSeenStates.has(id)) validationSeenStates.set(id,new Set());
      validationSeenStates.get(id).add(Number(update.value));
    }
    validationCursor=Number(data.next_frame_id || validationCursor);
    if ((data.updates || []).length) renderSignalActivityList();
    if (!validationInitialised && data.note) setText('validation-live-status',data.note);
    renderValidationIndicator();
  } catch(error) {
    setText('validation-live-status','Live validation unavailable');
    setText('validation-confirmation-message','Unable to load live candidate values: '+error.message);
  } finally {
    validationPollInFlight=false;
  }
}

async function saveValidationLock() {
  const candidate=selectedValidationCandidate();
  if(!candidate) return;
  const request={
    candidate_id:Number(candidate.candidate_id),
    label:$('validation-label').value.trim(),
    display_type:$('validation-display-type').value,
    minimum_value:Number($('validation-minimum').value||0),
    maximum_value:Number($('validation-maximum').value||0),
    unit:$('validation-unit').value.trim()
  };
  if(!request.label) { setText('validation-confirmation-message','Enter the interpretation label before confirming.'); return; }
  if(request.display_type==='binary' && candidate.bit_length!==1) { setText('validation-confirmation-message','Binary display is only valid for one-bit candidates.'); return; }
  if(request.display_type==='position' && request.maximum_value<=request.minimum_value) { setText('validation-confirmation-message','Set a maximum greater than the minimum.'); return; }
  if(request.display_type==='multistate' && candidate.bit_length<2) { setText('validation-confirmation-message','Multi-state display requires a multi-bit candidate.'); return; }
  try {
    const response=await fetch('/api/validation/lock',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(request)});
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Confirmation failed');
    candidate.locked_label=data.label;
    candidate.display_type=data.display_type;
    candidate.display_minimum=request.minimum_value;
    candidate.display_maximum=request.maximum_value;
    candidate.unit=request.unit;
    setText('validation-confirmation-message','Locked: '+data.label+'. This is a saved user confirmation; new contradictory evidence will remain visible.');
    loadValidationCandidateSettings(candidate);
  } catch(error) { setText('validation-confirmation-message','Could not save confirmation: '+error.message); }
}

async function unlockValidationCandidate() {
  const candidate=selectedValidationCandidate();
  if(!candidate || !candidate.locked_label) return;
  try {
    const response=await fetch('/api/validation/unlock',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({candidate_id:Number(candidate.candidate_id)})});
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Unlock failed');
    candidate.locked_label='';
    candidate.display_type='';
    candidate.unit='';
    setText('validation-confirmation-message','Confirmation unlocked. The previous decision remains in the interpretation history.');
    loadValidationCandidateSettings(candidate);
  } catch(error) { setText('validation-confirmation-message','Could not unlock interpretation: '+error.message); }
}

function openSignalValidation(candidate) {
  if (!candidate) return;
  $('validation-candidate-select').value=String(candidate.candidate_id);
  loadValidationCandidateSettings(candidate);
  const popover=$('validation-popover');
  if(popover){popover.hidden=false;document.body.classList.add('validation-open');}
}
function closeSignalValidation() {
  const popover=$('validation-popover');
  if(popover){popover.hidden=true;document.body.classList.remove('validation-open');}
}
function signalActivityIdentity(candidate) {
  const canID=Number.parseInt(String(candidate.can_id||'').replace(/^0x/i,''),16);
  return [Number(candidate.network_id||0),canID,candidate.format==='Extended'?1:0,
    Number(candidate.start_bit),Number(candidate.bit_length),String(candidate.byte_order||'')].join(':');
}

async function refreshHiddenSignalIdentities() {
  try {
    const response=await fetch('/api/signal-activity/hidden',{cache:'no-store'});
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not load hidden signals');
    hiddenSignalIdentities=new Set((data.hidden||[]).map(item=>[
      Number(item.network_id||0),Number(item.can_id),item.extended?1:0,
      Number(item.start_bit),Number(item.bit_length),String(item.byte_order||'')
    ].join(':')));
    renderSignalActivityList();
  } catch(error) {
    setText('validation-live-status','Hidden signal exclusions unavailable: '+error.message);
  }
}

async function refreshBackgroundNoiseIdentities() {
  try {
    const response=await fetch('/api/signal-activity/background-noise',{cache:'no-store'});
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not load background-noise records');
    backgroundNoiseIdentities=new Map((data.background_noise||[]).map(item=>[
      [Number(item.network_id||0),Number(item.can_id),item.extended?1:0,
       Number(item.start_bit),Number(item.bit_length),String(item.byte_order||'')].join(':'),
      Number(item.id)
    ]));
    renderSignalActivityList();
  } catch(error) {
    setText('validation-live-status','Background-noise records unavailable: '+error.message);
  }
}
async function resetAllBackgroundNoise() {
  if(backgroundNoiseRequestRunning || backgroundNoiseIdentities.size===0) return;
  const count=backgroundNoiseIdentities.size;
  if(!window.confirm('Restore all '+count.toLocaleString()+' background-noise signals? This removes only their exclusion classifications. Raw CAN frames, analysis evidence and manually hidden signals will be retained.')) return;
  backgroundNoiseRequestRunning=true;
  const button=$('signal-activity-reset-background');
  if(button) button.disabled=true;
  try {
    const response=await fetch('/api/signal-activity/background-noise',{
      method:'DELETE',cache:'no-store',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({all:true})
    });
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not reset background-noise exclusions');
    showBackgroundNoise=false;
    await refreshBackgroundNoiseIdentities();
    setText('validation-live-status',(data.restored||0).toLocaleString()+' background-noise exclusions reset. Raw CAN data and manual exclusions retained.');
  } catch(error) {
    setText('validation-live-status','Could not reset background-noise exclusions: '+error.message);
  } finally {
    backgroundNoiseRequestRunning=false;
    if(button) button.disabled=false;
    renderSignalActivityList();
  }
}

async function restoreBackgroundNoise(candidate) {
  if(backgroundNoiseRequestRunning) return;
  const recordID=backgroundNoiseIdentities.get(signalActivityIdentity(candidate));
  if(!recordID) return;
  backgroundNoiseRequestRunning=true;
  try {
    const response=await fetch('/api/signal-activity/background-noise',{
      method:'DELETE',cache:'no-store',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({id:recordID})
    });
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not restore signal');
    await refreshBackgroundNoiseIdentities();
    setText('validation-live-status','Signal restored from background-noise exclusions.');
  } catch(error) {
    setText('validation-live-status','Could not restore signal: '+error.message);
  } finally { backgroundNoiseRequestRunning=false; }
}
async function markSessionAsBackgroundNoise() {
  const button=$('signal-activity-mark-background');
  if(backgroundNoiseRequestRunning || !validationActivityWindowRunID ||
     validationActivityWindowEndFrameID<=validationActivityWindowStartFrameID) return;
  if(!window.confirm('Permanently classify every candidate signal observed during this completed test window as background noise? Raw CAN frames and analysis evidence will be kept.')) return;
  backgroundNoiseRequestRunning=true;
  if(button) button.disabled=true;
  try {
    const response=await fetch('/api/signal-activity/background-noise',{
      method:'POST',cache:'no-store',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({run_id:validationActivityWindowRunID,
        start_frame_id:validationActivityWindowStartFrameID,end_frame_id:validationActivityWindowEndFrameID})
    });
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not save background-noise session');
    validationActivityWindowMarkedBackground=true;
    await refreshBackgroundNoiseIdentities();
    setText('validation-live-status',(data.added||0).toLocaleString()+
      ' signals added to permanent background noise; '+(data.already_present||0).toLocaleString()+
      ' were already classified. Raw CAN data retained.');
  } catch(error) {
    setText('validation-live-status','Could not save background-noise session: '+error.message);
  } finally {
    backgroundNoiseRequestRunning=false;
    if(button) button.disabled=false;
    renderSignalActivityList();
  }
}

async function setSignalActivityHidden(candidate, hidden) {
  if(hiddenSignalRequestRunning) return;
  hiddenSignalRequestRunning=true;
  try {
    const response=await fetch('/api/signal-activity/hidden',{
      method:'POST',cache:'no-store',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({candidate_id:Number(candidate.candidate_id),hidden})
    });
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not save hidden signal');
    const key=signalActivityIdentity(candidate);
    if(hidden) hiddenSignalIdentities.add(key); else hiddenSignalIdentities.delete(key);
    renderSignalActivityList();
  } catch(error) {
    setText('validation-live-status','Could not save signal exclusion: '+error.message);
  } finally {
    hiddenSignalRequestRunning=false;
  }
}

function renderSignalActivityList() {
  const list=$('signal-activity-list');
  if (!list) return;
  const hideBackground=$('signal-activity-hide-background')?.checked===true;
  const filter=($('signal-activity-filter')?.value||'').trim().toLowerCase();
  const candidates=[...validationCandidates].filter(candidate=>{
    const id=Number(candidate.candidate_id);
    const attribution=validationAttributions.get(id);
    const classification=attribution?.classification||'insufficient_evidence';
    const identity=signalActivityIdentity(candidate);
    const isHidden=hiddenSignalIdentities.has(identity);
    const isBackground=backgroundNoiseIdentities.has(identity);
    if(isHidden && !showHiddenSignals) return false;
    if(isBackground && !showBackgroundNoise) return false;
    if(!validationActivityWindowStarted || !validationObservedInWindow.has(id)) return false;
    if(!isHidden && !isBackground && hideBackground && (classification==='background_confounded'||attribution?.baseline_active===true)) return false;
    const searchable=[candidate.can_id,'byte '+Math.floor(candidate.start_bit/8),
      'bit '+candidate.start_bit,candidate.locked_label,classification].join(' ').toLowerCase();
    return searchable.includes(filter);
  }).sort((a,b)=>{
    const aa=validationObservedInWindow.get(Number(a.candidate_id));
    const bb=validationObservedInWindow.get(Number(b.candidate_id));
    const af=aa?aa.frame_id:0, bf=bb?bb.frame_id:0;
    if(af!==bf) return bf-af;
    return Number(b.confidence||0)-Number(a.confidence||0);
  });
  const changedCount=validationActivity.size;
  const observedCandidates=validationCandidates.filter(candidate=>validationObservedInWindow.has(Number(candidate.candidate_id)));
  const hiddenCount=observedCandidates.filter(candidate=>hiddenSignalIdentities.has(signalActivityIdentity(candidate))).length;
  const learnedNoiseCount=observedCandidates.filter(candidate=>backgroundNoiseIdentities.has(signalActivityIdentity(candidate))).length;
  const baselineConfoundedCount=observedCandidates.filter(candidate=>{
    const attribution=validationAttributions.get(Number(candidate.candidate_id));
    return !hiddenSignalIdentities.has(signalActivityIdentity(candidate)) &&
      !backgroundNoiseIdentities.has(signalActivityIdentity(candidate)) &&
      (attribution?.classification==='background_confounded'||attribution?.baseline_active===true);
  }).length;
  const hiddenExcluded=!showHiddenSignals?hiddenCount:0;
  const noiseExcluded=!showBackgroundNoise?learnedNoiseCount:0;
  const baselineExcluded=hideBackground?baselineConfoundedCount:0;
  const hiddenToggle=$('signal-activity-toggle-hidden');
  if(hiddenToggle){hiddenToggle.hidden=hiddenCount===0;hiddenToggle.textContent=(showHiddenSignals?'Hide hidden':'Show hidden')+' ('+hiddenCount+')';hiddenToggle.setAttribute('aria-pressed',String(showHiddenSignals));}
  const backgroundToggle=$('signal-activity-toggle-background');
  if(backgroundToggle){backgroundToggle.hidden=backgroundNoiseIdentities.size===0;backgroundToggle.textContent=(showBackgroundNoise?'Hide background noise':'Show background noise')+' ('+backgroundNoiseIdentities.size+')';backgroundToggle.setAttribute('aria-pressed',String(showBackgroundNoise));}
  const resetBackgroundButton=$('signal-activity-reset-background');
  if(resetBackgroundButton){resetBackgroundButton.hidden=backgroundNoiseIdentities.size===0;resetBackgroundButton.textContent='Reset background-noise exclusions ('+backgroundNoiseIdentities.size+')';}
  const markBackgroundButton=$('signal-activity-mark-background');
  if(markBackgroundButton){
    markBackgroundButton.hidden=!validationActivityWindowStarted||validationActivityWindowActive||
      validationActivityWindowEndFrameID<=validationActivityWindowStartFrameID||validationActivityWindowMarkedBackground;
    markBackgroundButton.textContent='Mark session as background noise';
  }
  const testWindowButton=$('signal-activity-test-window');
  if(testWindowButton){
    testWindowButton.setAttribute('aria-pressed',String(validationActivityWindowActive));
    testWindowButton.textContent=validationActivityWindowActive?'End test window':validationActivityWindowStarted?'Start new test window':'Start test window';
  }
  setText('activity-candidate-count',candidates.length.toLocaleString());
  setText('activity-changed-count',changedCount.toLocaleString());
  const latest=[...validationObservedInWindow.values()].sort((a,b)=>b.frame_id-a.frame_id)[0];
  setText('activity-last-time',latest?new Date(latest.timestamp).toLocaleTimeString():'—');
  setText('activity-monitor-state',validationActivityWindowActive?'Testing':validationActivityWindowStarted?'Test ended':validationInitialised?'Ready':'Waiting');
  const observedCount=validationObservedInWindow.size;
  const windowDescription=validationActivityWindowActive?'live signals observed during this test':validationActivityWindowStarted?'live signals observed in the completed test':'signals appear here after a test window starts';
  const exclusions=[];
  if(hiddenExcluded) exclusions.push(hiddenExcluded.toLocaleString()+' manually hidden');
  if(noiseExcluded) exclusions.push(noiseExcluded.toLocaleString()+' learned noise');
  if(baselineExcluded) exclusions.push(baselineExcluded.toLocaleString()+' baseline-confounded');
  setText('signal-activity-summary',observedCount.toLocaleString()+' live signals · '+changedCount.toLocaleString()+' changed · '+windowDescription+
    (exclusions.length?' · excluded: '+exclusions.join(', '):''));
  list.replaceChildren();
  if(!candidates.length){
    const empty=document.createElement('div'); empty.className='placeholder';
    empty.textContent=validationActivityWindowStarted?'No candidate signals have been read from live frames during this test window yet.':'Start a test window to show only signals actually read from live CAN frames.';
    list.appendChild(empty); return;
  }
  for(const candidate of candidates){
    const id=Number(candidate.candidate_id), live=validationValues.get(id);
    const value=live&&Number.isFinite(live.receivedAt)&&performance.now()-live.receivedAt<=3000?Number(live.value):null, activity=validationActivity.get(id);
    const row=document.createElement('div');
    const isHidden=hiddenSignalIdentities.has(signalActivityIdentity(candidate));
    const isBackground=backgroundNoiseIdentities.has(signalActivityIdentity(candidate));
    row.className='signal-activity-row'+(activity?' recent':'')+(isHidden?' hidden-signal':'')+(isBackground?' background-noise':'');
    row.tabIndex=0; row.setAttribute('role','button');
    row.setAttribute('aria-label','Open '+(candidate.locked_label||candidate.can_id)+' signal validation');
    row.addEventListener('click',()=>openSignalValidation(candidate));
    row.addEventListener('keydown',event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();openSignalValidation(candidate);}});
    const name=document.createElement('span'); name.className='signal-activity-row-name';
    name.textContent=(candidate.locked_label||candidate.can_id)+' · '+candidate.start_bit+':'+candidate.bit_length;
    const visual=document.createElement('span'); visual.className='signal-activity-row-visual';
    const current=document.createElement('span'); current.className='signal-activity-value';
    current.textContent=value===null?'—':String(value)+(candidate.unit||''); visual.appendChild(current);
    const displayType=candidate.display_type||'';
    if(displayType==='binary'||(!displayType&&candidate.bit_length===1)){
      const square=document.createElement('span'); square.className='signal-activity-binary'+(value!==null&&value!==0?' active':'');
      visual.appendChild(square);
    } else if(displayType==='position'||(!displayType&&candidate.unique_values>8)){
      const track=document.createElement('span'); track.className='signal-activity-track';
      const fill=document.createElement('span'); fill.className='signal-activity-fill';
      const minimum=Number(displayType==='position'?candidate.display_minimum:candidate.minimum_value);
      const maximum=Number(displayType==='position'?candidate.display_maximum:candidate.maximum_value);
      const percent=value===null||maximum<=minimum?0:Math.max(0,Math.min(100,(value-minimum)/(maximum-minimum)*100));
      fill.style.width=percent.toFixed(1)+'%'; track.appendChild(fill); visual.appendChild(track);
    } else {
      const state=document.createElement('span'); state.className='signal-activity-state'; state.textContent=value===null?'—':'●'; visual.appendChild(state);
    }
    const hide=document.createElement('button'); hide.type='button'; hide.className='signal-activity-hide-one';
    hide.textContent=isBackground?'BG':isHidden?'HIDDEN':'×';
    hide.title=isBackground?'Restore signal from background-noise exclusions':isHidden?'Excluded from Signal Activity':'Hide signal in future Signal Activity sessions';
    hide.setAttribute('aria-label',isBackground?'Restore '+candidate.can_id+' from background noise':isHidden?'Signal is hidden from normal activity view':'Hide '+candidate.can_id+' bit '+candidate.start_bit);
    if(isBackground) hide.addEventListener('click',event=>{event.stopPropagation();restoreBackgroundNoise(candidate);});
    else if(isHidden){hide.disabled=true;hide.classList.add('is-hidden');}
    else hide.addEventListener('click',event=>{event.stopPropagation();setSignalActivityHidden(candidate,true);});
    row.append(name,visual,hide); list.appendChild(row);
  }
}
$('signal-activity-filter').addEventListener('input',renderSignalActivityList);

let manualSelectedSessionID=0;
let manualSessionStatus='';
let manualActivityPayload=null;
let manualNoiseRecords=[];
let manualDiscoveries=[];
let manualActivityBusy=false;

function manualMessageIdentity(message) {
  return [Number(message.network_id),Number(message.can_id),message.extended?1:0].join(':');
}
function renderManualDiscoveries() {
  const list=$('manual-discovery-list');
  if(!list)return;
  list.replaceChildren();
  $('manual-discovery-count').textContent=manualDiscoveries.length+' registered';
  if(!manualDiscoveries.length){list.textContent='No messages have been named or categorised yet. Open a message in Signal Activity to register one.';return;}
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
}
async function refreshManualDiscoveries() {
  const data=await manualJSON('/api/discoveries/manual-messages');
  manualDiscoveries=data.discoveries||[];
  renderManualDiscoveries();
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
        if(bit.transitions>0){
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
$('validation-popover')?.querySelector('.validation-popover-close')?.addEventListener('click',closeSignalValidation);
$('validation-popover')?.querySelector('.validation-popover-scrim')?.addEventListener('click',closeSignalValidation);
document.addEventListener('keydown',event=>{if(event.key==='Escape'&&!$('validation-popover')?.hidden)closeSignalValidation();});

$('signal-activity-hide-background').addEventListener('change',renderSignalActivityList);
$('signal-activity-test-window').addEventListener('click',async()=>{
  if(validationActivityWindowActive){
    try {
      const response=await fetch('/api/validation/live?boundary=1',{cache:'no-store'});
      const data=await response.json();
      if(!response.ok) throw new Error(data.error||'Could not close test-window boundary');
      validationActivityWindowEndFrameID=Number(data.window_start_frame_id||validationCursor);
    } catch(error) {
      validationActivityWindowEndFrameID=validationCursor;
      setText('validation-live-status','Test window ended using the latest received frame boundary.');
    }
    validationActivityWindowActive=false;
    renderSignalActivityList();
    return;
  }
  let boundary=validationCursor;
  try {
    const response=await fetch('/api/validation/live?boundary=1',{cache:'no-store'});
    const data=await response.json();
    if(!response.ok) throw new Error(data.error||'Could not establish test-window boundary');
    boundary=Number(data.window_start_frame_id||boundary);
  } catch(error) {
    setText('validation-live-status','Using the latest received frame as the test boundary.');
  }
  validationActivity.clear();
  validationObservedInWindow.clear();
  showHiddenSignals=false;
  showBackgroundNoise=false;
  validationActivityWindowStarted=true;
  validationActivityWindowActive=true;
  validationActivityWindowStartFrameID=boundary;
  validationActivityWindowEndFrameID=0;
  validationActivityWindowRunID=validationRunID;
  validationActivityWindowMarkedBackground=false;
  renderSignalActivityList();
});
$('signal-activity-mark-background').addEventListener('click',markSessionAsBackgroundNoise);
$('signal-activity-toggle-background').addEventListener('click',()=>{showBackgroundNoise=!showBackgroundNoise;renderSignalActivityList();});
$('signal-activity-reset-background').addEventListener('click',resetAllBackgroundNoise);
$('signal-activity-toggle-hidden').addEventListener('click',()=>{showHiddenSignals=!showHiddenSignals;renderSignalActivityList();});

$('validation-candidate-select').addEventListener('change',()=>loadValidationCandidateSettings(selectedValidationCandidate()));
$('validation-display-type').addEventListener('change',renderValidationIndicator);
$('validation-minimum').addEventListener('input',renderValidationIndicator);
$('validation-maximum').addEventListener('input',renderValidationIndicator);
$('validation-lock-button').addEventListener('click',saveValidationLock);
$('validation-unlock-button').addEventListener('click',unlockValidationCandidate);
$('validation-set-minimum').addEventListener('click',()=>{
  const live=validationValues.get(Number($('validation-candidate-select').value));
  if(!live || !Number.isFinite(live.receivedAt) || performance.now()-live.receivedAt>3000) { setText('validation-confirmation-message','No live value is available to calibrate the lower endpoint.'); return; }
  $('validation-minimum').value=String(live.value);
  renderValidationIndicator();
});
$('validation-set-maximum').addEventListener('click',()=>{
  const live=validationValues.get(Number($('validation-candidate-select').value));
  if(!live || !Number.isFinite(live.receivedAt) || performance.now()-live.receivedAt>3000) { setText('validation-confirmation-message','No live value is available to calibrate the upper endpoint.'); return; }
  $('validation-maximum').value=String(live.value);
  renderValidationIndicator();
});

refreshLiveValidation(true);
refreshHiddenSignalIdentities();
refreshBackgroundNoiseIdentities();
setInterval(() => {
  refreshLiveValidation(false);
  if (!$('signal-activity').hidden) {
    renderSignalActivityList();
  }
  if (!$('validation-popover')?.hidden) renderValidationIndicator();
},1000);
</script>
</body>
</html>`
