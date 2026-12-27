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
	odometer *OdometerState
	odometerTest *OdometerDiscoveryState
	diagnostics diagnosticState
}

type Status struct {
	AdapterConnected       bool   `json:"adapter_connected"`
	AdapterName            string `json:"adapter_name"`
	InterfaceExists        bool   `json:"interface_exists"`
	InterfaceState         string `json:"interface_state"`
	InterfaceDetails       string `json:"interface_details"`
	DatabaseFrames         int64  `json:"database_frames"`
	DatabaseCaptures       int64  `json:"database_captures"`
	DatabaseMessages       int64  `json:"database_messages"`
	LiveFramesReceived int64 `json:"live_frames_received"`
	RecordingActive bool `json:"recording_active"`
	ReceiverRunning        bool   `json:"receiver_running"`
	ServerTime             string `json:"server_time"`
	Mode                   string `json:"mode"`
	CaptureInterface       string `json:"capture_interface"`
	NetworkType            string `json:"network_type"`
	ModeError              string `json:"mode_error,omitempty"`
	CaptureInterfaceExists bool   `json:"capture_interface_exists"`
	CaptureInterfaceUp     bool   `json:"capture_interface_up"`
	CaptureInterfaceState  string  `json:"capture_interface_state"`
	OdometerReady          bool    `json:"odometer_ready"`
	OdometerRunning        bool    `json:"odometer_running"`
	OdometerMiles          float64 `json:"odometer_miles"`
	OdometerKM uint32 `json:"odometer_km"`
	OdometerStatus         string  `json:"odometer_status"`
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
	captureManager.sessionOnly = true
	app := &App{db: db, capture: captureManager, odometer: NewOdometerState(), odometerTest: NewOdometerDiscoveryState()}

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
	mux.HandleFunc("/api/parking", app.handleParkingReading)
	mux.HandleFunc("/api/parking/calibration", app.handleParkingCalibration)
	mux.HandleFunc("/api/odometer", app.handleOdometerDiscovery)
	mux.HandleFunc("/api/odometer/report", app.handleOdometerReport)
	mux.HandleFunc("/api/discoveries/diagnostic", app.handleDiagnosticDiscoveries)
	mux.HandleFunc("/api/can/ms-bitrate-discovery", app.handleMSCANBitrateDiscovery)
	mux.HandleFunc("/api/can/ms-bitrate", app.handleMSCANConfiguration)
	mux.HandleFunc("/api/diagnostics/receivers", app.handleReceiverDiagnostics)
	mux.HandleFunc("/api/activity-sessions", app.handleActivitySessions)
	mux.HandleFunc("/api/activity-sessions/start", app.handleActivitySessionStart)
	mux.HandleFunc("/api/activity-preferences", app.handleActivityPreferences)
	mux.HandleFunc("/api/activity-sessions/grid", app.handleActivityGrid)
	mux.HandleFunc("/api/activity-sessions/grid/message", app.handleActivityGridMessage)
	mux.HandleFunc("/api/activity-sessions/grid/field-filter", app.handleActivityGridFieldFilter)
	mux.HandleFunc("/api/activity-sessions/grid/filter", app.handleActivityGridFilter)
	mux.HandleFunc("/api/activity-sessions/end", app.handleActivitySessionEnd)
	mux.HandleFunc("/api/activity-sessions/activity", app.handleRawActivity)
	mux.HandleFunc("/api/activity-sessions/activity/reset", app.handleResetActivityWindow)
	mux.HandleFunc("/api/activity-sessions/background-noise", app.handleManualBackgroundNoise)
	mux.HandleFunc("/api/activity-sessions/background-noise/bulk", app.handleBulkManualBackgroundNoise)
	mux.HandleFunc("/api/discoveries/manual-messages", app.handleManualMessageDiscoveries)
	mux.HandleFunc("/api/discoveries/manual-fields", app.handleManualFieldDiscoveries)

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
			if err := captureManager.stopAndWait(); err != nil {
				log.Printf("Could not confirm capture finalisation during shutdown: %v", err)
			}
		}

		// The receiver supervisor has now stopped every capture process. Bring
		// both app-owned physical interfaces DOWN, including can1; the aggregate
		// capture status cannot identify every concurrently active interface.
		for _, name := range []string{"can0", "can1"} {
			if !canInterfacePresentFor(name) {
				continue
			}
			if err := verifyCANAdapterIdentity(name); err != nil {
				log.Printf("Leaving %s unchanged during shutdown because adapter identity is not verified: %v", name, err)
				continue
			}
			canControlMutex.Lock()
			output, err := canCommand("link", "set", name, "down")
			canControlMutex.Unlock()
			if err != nil {
				log.Printf("Could not bring %s DOWN during shutdown: %s (%v)", name, output, err)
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
	if err := initDiagnosticDiscoveries(db); err != nil { return err }
	if err := initParkingCalibration(db); err != nil { return err }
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

func (a *App) handleOdometer(w http.ResponseWriter,r *http.Request) {
	if r.Method!=http.MethodPost{writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"POST required"});return}
	var request struct{Action string `json:"action"`}
	if err:=json.NewDecoder(r.Body).Decode(&request);err!=nil{writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid request"});return}
	switch request.Action{
	case "stop":if !a.odometer.stop(){writeJSON(w,http.StatusConflict,map[string]string{"error":"No odometer read is running"});return};writeJSON(w,http.StatusAccepted,map[string]string{"status":"Stopping"})
	case "start":ctx,ok:=a.odometer.begin();if !ok{writeJSON(w,http.StatusConflict,map[string]string{"error":"Odometer read is already running or a reading has already been acquired"});return};go a.runOdometerAcquisition(ctx);writeJSON(w,http.StatusAccepted,map[string]string{"status":"Started"})
	default:writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Action must be start or stop"})
	}
}
func (a *App) runOdometerAcquisition(parent context.Context) {
	ctx,cancel:=context.WithTimeout(parent,4*time.Second);defer cancel()
	canControlMutex.Lock();defer canControlMutex.Unlock()
	if ctx.Err()!=nil{a.odometer.finish(ctx.Err());return}
	source,err:=selectedCaptureSource()
	if err==nil&&(source.networkType!="physical"||source.interfaceName!="can0"){err=errOdometerModeChanged}
	captureWasRunning:=false
	if err==nil{captureWasRunning=a.capture.getStatusForInterface("can0").Running;if captureWasRunning{err=a.capture.stopAndWaitInterface("can0")}}
	if err==nil&&ctx.Err()==nil{err=ensureAutomaticCaptureSource(source)}
	if err==nil&&ctx.Err()==nil{err=a.acquireOdometer(ctx)}
	if ctx.Err()!=nil&&err==nil{err=ctx.Err()}
	if captureWasRunning{
		current,sourceErr:=selectedCaptureSource()
		if sourceErr==nil&&current.networkType=="physical"&&current.interfaceName=="can0"{
			if setupErr:=ensureAutomaticCaptureSource(current);setupErr!=nil{if err==nil{err=fmt.Errorf("odometer read completed but HS-CAN could not be restored: %w",setupErr)}}else if startErr:=a.capture.startSource(current);startErr!=nil{if err==nil{err=fmt.Errorf("odometer read completed but passive capture could not restart: %w",startErr)}}
		}
	}
	a.odometer.finish(err)
}

func (a *App) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	status := Status{
		AdapterName:   "CANable V2 (gs_usb)",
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

	// Capture frame_count is updated atomically with every raw-frame batch.
	// Summing the small captures table avoids a full scan of millions of raw
	// CAN rows every time the dashboard refreshes.
	counts := []struct {
		query string
		dest  *int64
	}{
		{"SELECT COALESCE(SUM(frame_count), 0) FROM captures", &status.DatabaseFrames},
		{"SELECT COUNT(*) FROM captures", &status.DatabaseCaptures},
		{"SELECT COUNT(*) FROM can_messages", &status.DatabaseMessages},
	}

	for _, item := range counts {
		if err := a.db.QueryRowContext(ctx, item.query).Scan(item.dest); err != nil {
			log.Printf("Database status query failed: %v", err)
		}
	}

	if a.capture != nil {
		status.ReceiverRunning = a.capture.getStatus().Running
		status.LiveFramesReceived, status.RecordingActive = a.capture.receiveTotals()
	}
	status.OdometerStatus = "Waiting for live HS-CAN 0x342"
	if sourceErr != nil || source.networkType != "physical" || source.interfaceName != "can0" {
		status.OdometerStatus = "Waiting for VAN"
	} else if a.capture != nil {
		if km, ok := a.capture.passiveOdometer(); ok {
			status.OdometerReady = true
			status.OdometerKM = km
			status.OdometerMiles = float64(km) * 0.621371192237334
			status.OdometerStatus = "Live · provisional"
		}
	}
	writeJSON(w, http.StatusOK, status)
}

func (a *App) handleParkingReading(w http.ResponseWriter, r *http.Request) {
 if r.Method != http.MethodGet { w.WriteHeader(http.StatusMethodNotAllowed); return }
 source, err := selectedCaptureSource()
 if err != nil || source.networkType != "physical" || source.interfaceName != "can0" || a.capture == nil {
  writeJSON(w, http.StatusOK, map[string]interface{}{"ready":false}); return
 }
 reading, ready := a.capture.freshParkingReading()
 writeJSON(w, http.StatusOK, map[string]interface{}{"ready":ready,"reading":reading})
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
<meta name="theme-color" content="#0d1115">
<title>CAN Intelligence</title>
<style>
:root {
  color-scheme:dark;
  --bg:#0d1115;
  --surface:#151b21;
  --surface-raised:#1c242c;
  --surface-inset:#10161b;
  --line:#303a44;
  --line-soft:rgba(154,167,178,.15);
  --text:#e8edf1;
  --muted:#a0acb6;
  --accent:#70d7bd;
  --accent-strong:#3eaa91;
  --blue:#8bbfe8;
  --orange:#e4b66f;
  --red:#e47b7b;
  --radius:12px;
  --radius-sm:8px;
  --space-1:4px;
  --space-2:8px;
  --space-3:12px;
  --space-4:16px;
  --space-5:24px;
  --space-6:32px;
  --topbar-height:64px;
  font-synthesis:none;
}
* { box-sizing:border-box; }
html { min-width:320px; background:var(--bg); scroll-behavior:smooth; }
body {
  margin:0; min-width:320px; min-height:100vh;
  background:var(--bg); color:var(--text);
  font-family:system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;
  font-size:14px; line-height:1.5; letter-spacing:.005em;
  -webkit-font-smoothing:antialiased;
}
[hidden] { display:none!important; }
button,input,select,textarea { font:inherit; }
button { cursor:pointer; }
button:disabled { cursor:not-allowed; opacity:.48; }
:focus-visible { outline:2px solid var(--accent); outline-offset:3px; }
a { color:var(--blue); }
.site-top {
  position:sticky; top:0; z-index:20;
  background:rgba(13,17,21,.96);
  border-bottom:1px solid var(--line);
  backdrop-filter:blur(16px); -webkit-backdrop-filter:blur(16px);
}
header {
  min-height:var(--topbar-height); max-width:1280px; margin:0 auto;
  padding:12px 24px; display:flex; align-items:center;
  justify-content:space-between; gap:16px;
}
.brand { display:flex; align-items:center; gap:12px; min-width:0; }
.logo {
  width:38px; height:38px; flex:0 0 38px; border-radius:10px;
  display:grid; place-items:center; background:#1d3835;
  color:var(--accent); font-size:22px; font-weight:700;
}
h1 { margin:0; font-size:15px; font-weight:700; letter-spacing:-.02em; }
.subtitle { color:var(--muted); font-size:11px; margin-top:1px; }
.header-status {
  color:var(--muted); font-size:11px; line-height:1.4;
  text-align:right; white-space:nowrap; font-variant-numeric:tabular-nums;
}
.dot {
  display:inline-block; width:8px; height:8px; margin-right:7px;
  border-radius:50%; background:var(--muted); vertical-align:middle;
}
.dot.good { background:var(--accent); }
.dot.warn { background:var(--orange); }
.dot.bad { background:var(--red); }
nav {
  max-width:1280px; margin:0 auto; padding:0 24px;
  display:flex; align-items:center; gap:4px;
  border-bottom:1px solid var(--line); background:var(--bg);
}
nav button {
  min-height:42px; padding:9px 15px; border:0; border-bottom:2px solid transparent;
  border-radius:7px 7px 0 0; background:transparent; color:var(--muted);
  font-size:12px; font-weight:650; white-space:nowrap;
}
nav button:hover { color:var(--text); background:rgba(255,255,255,.035); }
nav button.active { color:var(--accent); border-bottom-color:var(--accent); background:rgba(112,215,189,.07); }
main { width:min(100% - 48px,1160px); margin:0 auto; padding:28px 0 56px; }
.eyebrow { color:var(--accent); font-size:10px; font-weight:750; letter-spacing:1.35px; text-transform:uppercase; }
h2 { margin:7px 0 6px; font-size:clamp(22px,2.6vw,28px); line-height:1.2; font-weight:720; letter-spacing:-.04em; }
h3 { margin:0; font-size:15px; font-weight:680; letter-spacing:-.015em; }
.intro { max-width:760px; margin:0 0 22px; color:var(--muted); font-size:13px; line-height:1.6; }
.section-title { margin:28px 0 11px; color:var(--muted); font-size:10px; font-weight:750; letter-spacing:1.15px; text-transform:uppercase; }
.grid { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:12px; }
.card {
  min-width:0; padding:16px; border:1px solid var(--line);
  border-radius:var(--radius); background:var(--surface);
}
.metric-label { color:var(--muted); font-size:10px; font-weight:700; letter-spacing:.8px; text-transform:uppercase; }
.metric-value {
  margin-top:9px; font-size:clamp(21px,2.2vw,26px); line-height:1.15;
  font-weight:730; letter-spacing:-.04em; overflow-wrap:anywhere;
  font-variant-numeric:tabular-nums;
}
.metric-note { color:var(--muted); font-size:12px; line-height:1.5; }
.panel {
  margin-top:12px; overflow:hidden; border:1px solid var(--line);
  border-radius:var(--radius); background:var(--surface);
}
.panel-head {
  min-height:48px; padding:12px 16px; display:flex; align-items:center;
  justify-content:space-between; gap:12px; border-bottom:1px solid var(--line);
}
.panel-head strong { font-size:13px; font-weight:680; }
.panel-body { padding:16px; }
.status-row {
  min-height:42px; padding:10px 0; display:flex; justify-content:space-between;
  align-items:flex-start; gap:16px; border-bottom:1px solid var(--line-soft);
}
.status-row:last-child { border:0; }
.status-row span:first-child { color:var(--muted); }
.status-row span:last-child {
  max-width:62%; text-align:right; overflow-wrap:anywhere;
  font-variant-numeric:tabular-nums;
}
.notice {
  margin-top:16px; padding:13px 15px; border:1px solid #66553b;
  border-radius:var(--radius-sm); background:#29251e; color:#f0d6aa; line-height:1.55;
}
.placeholder {
  padding:28px 18px; border:1px dashed var(--line); border-radius:var(--radius);
  background:var(--surface-inset); color:var(--muted); text-align:center; line-height:1.6;
}
.placeholder strong { display:block; margin-bottom:5px; color:var(--text); }
pre {
  max-height:220px; overflow:auto; padding:13px; border-radius:var(--radius-sm);
  background:var(--surface-inset); color:#c4d4dc;
  white-space:pre-wrap; overflow-wrap:anywhere;
  font:12px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace;
}
footer { margin-top:32px; color:var(--muted); font-size:11px; text-align:center; }
input,select,textarea {
  width:100%; min-width:0; min-height:42px; padding:9px 11px;
  border:1px solid var(--line); border-radius:var(--radius-sm);
  background:var(--surface-inset); color:var(--text); accent-color:var(--accent);
}
textarea { min-height:76px; resize:vertical; }
input::placeholder,textarea::placeholder { color:#87949e; opacity:1; }
label { display:block; color:var(--muted); font-size:11px; font-weight:650; }
label input,label select,label textarea { margin-top:6px; color:var(--text); font-weight:400; }
button,.action-button,.signal-activity-filter-button {
  transition:background .15s,border-color .15s,color .15s,transform .15s;
}
button:active,.action-button:active { transform:translateY(1px); }
.signal-activity-toolbar {
  margin:14px 0 10px; display:flex; align-items:center; flex-wrap:wrap; gap:8px;
}
.signal-activity-filter-button,.action-button {
  min-height:42px; padding:9px 12px; border:1px solid var(--line);
  border-radius:var(--radius-sm); background:var(--surface-raised);
  color:var(--text); font-size:12px; font-weight:650;
}
.signal-activity-filter-button:hover,.action-button:hover { border-color:#52616d; background:#25303a; }
.signal-activity-filter-button:disabled,.action-button:disabled { opacity:.45; }
.action-button.primary {
  border-color:#347768; background:#183a34; color:#9be5d2;
}
.action-button.danger {
  border-color:#754848; background:#382525; color:#f0aaaa;
}
.control-grid { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:10px; margin-top:16px; }
.control-message {
  margin-top:14px; padding:12px; border:1px solid var(--line);
  border-radius:var(--radius-sm); color:var(--muted); line-height:1.5; overflow-wrap:anywhere;
}
.control-message.success { border-color:#347768; color:var(--accent); }
.control-message.error { border-color:#754848; color:#f0aaaa; }
.discovery-details {
  margin:14px 0; overflow:hidden; border:1px solid var(--line);
  border-radius:var(--radius); background:var(--surface);
}
.discovery-details > summary,.discovery-group > summary {
  min-height:48px; padding:13px 16px; display:flex; align-items:center;
  justify-content:space-between; gap:12px; cursor:pointer; list-style:none; font-weight:680;
}
.discovery-details > summary::-webkit-details-marker,.discovery-group > summary::-webkit-details-marker { display:none; }
.discovery-details > summary::after,.discovery-group > summary::after { content:"+"; color:var(--accent); font-size:19px; }
.discovery-details[open] > summary,.discovery-group[open] > summary { border-bottom:1px solid var(--line); }
.discovery-details[open] > summary::after,.discovery-group[open] > summary::after { content:"−"; }
.discovery-details > .panel { margin:0; border:0; border-radius:0; }
.discovery-group {
  margin:12px 0; overflow:hidden; border:1px solid var(--line);
  border-radius:var(--radius); background:var(--surface);
}
.discovery-group > .discovery-details { margin:0; border:0; border-bottom:1px solid var(--line-soft); border-radius:0; background:transparent; }
.discovery-group > .discovery-details:last-child { border-bottom:0; }
.discovery-group > .discovery-details > summary { padding-left:25px; font-size:12px; }
.discovery-group > .discovery-details > .panel { margin:0 12px 12px; border-radius:var(--radius-sm); }
.function-grid { margin:12px 0 22px; }
.function-card { display:flex; flex-direction:column; gap:8px; min-height:145px; }
.function-card h3 { margin:0; font-size:15px; }
.function-card .function-count { font-size:24px; font-weight:750; font-variant-numeric:tabular-nums; }
.function-card .function-note { color:var(--muted); font-size:12px; line-height:1.45; }
.function-card .function-status {
  align-self:flex-start; padding:4px 9px; border:1px solid #66553b;
  border-radius:20px; background:#29251e; color:#f0d6aa; font-size:11px;
}
table { border-collapse:separate!important; border-spacing:0; }
th { color:var(--muted); font-size:10px; letter-spacing:.06em; text-transform:uppercase; }
td,th { border-bottom-color:var(--line-soft)!important; }
.signal-activity-list { min-width:0; }
.activity-workspace { display:grid; grid-template-columns:minmax(260px,.78fr) minmax(0,1.5fr); gap:14px; align-items:start; }
.message-browser,.message-inspector {
  min-width:0; overflow:hidden; border:1px solid var(--line);
  border-radius:var(--radius); background:var(--surface);
}
.message-browser-head,.message-inspector-head {
  padding:13px 14px; border-bottom:1px solid var(--line);
}
.message-browser-head { display:flex; justify-content:space-between; align-items:center; gap:8px; }
.message-browser-list { max-height:68vh; overflow:auto; padding:6px; }
.message-list-item {
  width:100%; min-height:64px; margin:2px 0; padding:10px 11px;
  display:flex; flex-direction:column; justify-content:center; gap:4px;
  border:1px solid transparent; border-radius:var(--radius-sm);
  background:transparent; color:var(--text); text-align:left;
}
.message-list-item:hover { background:var(--surface-raised); }
.message-list-item.is-live-active { animation:message-live-pulse .85s ease-out; }
@keyframes message-live-pulse {
  0% { background:#28594f; border-color:var(--accent); }
  100% { background:transparent; border-color:transparent; }
}
.message-list-item[aria-pressed="true"] {
  border-color:#356e62; background:#1a302d;
}
.message-list-top,.message-list-meta {
  display:flex; justify-content:space-between; align-items:center; gap:8px;
}
.message-list-id,.can-id,.mono {
  font-family:ui-monospace,SFMono-Regular,Consolas,monospace;
  font-variant-numeric:tabular-nums;
}
.message-list-id { font-size:13px; font-weight:750; letter-spacing:.01em; }
.message-list-meta { color:var(--muted); font-size:11px; }
.message-inspector-head { display:flex; align-items:flex-start; justify-content:space-between; gap:12px; }
.message-inspector-title { min-width:0; }
.message-inspector-title .can-id { color:var(--accent); font-size:20px; font-weight:750; }
.message-inspector-title .metric-note { margin-top:3px; }
.message-inspector-body { padding:14px; }
.inspector-actions { display:flex; align-items:center; flex-wrap:wrap; gap:8px; }
.inspector-back { display:none; }
.message-editor {
  margin:0 0 14px; padding:13px; border:1px solid var(--line-soft);
  border-radius:var(--radius-sm); background:var(--surface-inset);
}
.message-editor-fields { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:9px; margin-top:10px; }
.message-editor-fields label:last-child { grid-column:1/-1; }
.byte-card {
  margin-top:10px; padding:12px; border:1px solid var(--line-soft);
  border-radius:var(--radius-sm); background:#171f26;
}
.byte-head { display:flex; align-items:center; justify-content:space-between; gap:10px; flex-wrap:wrap; }
.byte-stats { color:var(--muted); font-size:11px; font-variant-numeric:tabular-nums; }
.bit-grid { display:grid; grid-template-columns:repeat(8,minmax(0,1fr)); gap:6px; margin-top:10px; }
.bit-cell {
  min-width:0; min-height:86px; padding:8px 6px;
  border:1px solid var(--line); border-radius:7px; background:var(--surface);
}
.bit-cell.is-active { border-color:#477f72; background:#1b302c; }
.bit-cell.is-quiet { background:var(--surface-inset); }
.bit-cell strong { display:block; font-size:11px; }
.bit-cell .bit-stats { margin-top:4px; color:var(--muted); font-size:10px; line-height:1.35; overflow-wrap:anywhere; }
.bit-cell .signal-activity-filter-button { width:100%; min-height:36px; margin-top:7px; padding:6px 4px; font-size:10px; }
.message-inspector-popover {
  position:fixed; inset:0; z-index:60; display:grid; place-items:center;
  margin:0!important; padding:14px; border:0!important; border-radius:0!important;
  background:rgba(4,8,12,.78); backdrop-filter:blur(5px);
}
.message-inspector-popover > .panel-body {
  width:min(900px,100%); max-height:88vh; overflow-y:auto; padding:14px;
  border:1px solid #3b5365; border-radius:var(--radius); background:var(--surface);
  box-shadow:0 20px 70px rgba(0,0,0,.55);
}
.message-inspector-popover > .panel-body > .message-popover-close { float:right; min-height:36px; }
.message-inspector-popover .message-inspector {
  width:min(900px,100%); max-height:88vh; overflow-y:auto;
  border-color:#3b5365; box-shadow:0 20px 70px rgba(0,0,0,.55);
}
.message-inspector-popover .message-inspector-body { max-height:calc(88vh - 70px); overflow-y:auto; }
.message-inspector-popover .inspector-close { min-height:38px; flex:0 0 auto; }
.message-inspector-popover .bit-grid {
  display:grid; grid-template-columns:repeat(8,minmax(0,1fr)); gap:5px; margin-top:8px;
}
.message-inspector-popover .bit-grid-cell {
  min-width:0; min-height:0; aspect-ratio:1; padding:0; border-radius:8px;
  font:700 12px/1 ui-monospace,SFMono-Regular,Consolas,monospace; cursor:pointer;
}
.message-inspector-popover .bit-grid-cell.is-bit-active {
  background:#164d80; border-color:#69baff; color:#fff;
  box-shadow:0 0 0 1px rgba(75,169,255,.28);
}
.message-inspector-popover .bit-grid-cell.is-bit-flashing { animation:bit-blue-flash .72s ease-out; }
.message-inspector-popover .bit-definition-editor { margin:10px 0 4px; padding:8px; border:1px solid var(--line); border-radius:8px; background:var(--surface-inset); }
@keyframes bit-blue-flash {
  0% { background:#164d80; border-color:#69baff; box-shadow:0 0 0 2px rgba(75,169,255,.45),0 0 15px rgba(75,169,255,.55); }
  100% { background:var(--surface-inset); border-color:var(--line); box-shadow:none; }
}
.activity-tools { display:flex; align-items:end; gap:12px; margin:12px 0; }
.activity-tools label { width:min(100%,360px); }
.activity-tools .metric-note { margin-bottom:10px; }
.discovery-section { margin:12px 0 20px; }
.discovery-section-title {
  margin:0 0 6px; padding-bottom:8px; border-bottom:1px solid var(--line);
  color:var(--muted); font-size:10px; font-weight:750; letter-spacing:1px; text-transform:uppercase;
}
.discovery-row {
  min-width:0; padding:13px 0; display:flex; align-items:flex-start;
  justify-content:space-between; gap:14px; border-bottom:1px solid var(--line-soft);
}
.discovery-row:last-child { border-bottom:0; }
.discovery-row-detail { min-width:0; }
.discovery-row-detail strong { display:block; overflow-wrap:anywhere; }
.discovery-row-meta { margin-top:3px; color:var(--muted); font-size:11px; line-height:1.5; overflow-wrap:anywhere; }
.discovery-row-description { margin-top:5px; color:var(--muted); font-size:12px; }
#manual-session-summary { margin:10px 0; font-variant-numeric:tabular-nums; }
#manual-session-status { flex:1 1 100%; }
#manual-noise-list > div { gap:10px; padding:9px 0!important; border-bottom:1px solid var(--line-soft)!important; }
.activity-mode-switch { display:flex; align-items:center; gap:6px; }
.activity-mode-button {
  width:42px; height:42px; padding:0; display:grid; place-items:center;
  border:1px solid var(--line); border-radius:9px;
  background:var(--surface-raised); color:var(--muted); cursor:pointer;
}
.activity-mode-button svg { width:19px; height:19px; display:block; }
.activity-mode-button.active {
  background:var(--accent-soft); border-color:var(--accent);
  color:var(--accent);
}
.activity-mode-button:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
.activity-mode-button:disabled { opacity:.45; cursor:not-allowed; }
.activity-mode-button.session-start { color:#36b37e; border-color:#27845c; }
.activity-mode-button.session-start:hover { color:#65d6a2; border-color:#36b37e; }
.activity-mode-button.session-end { color:#e06b6b; border-color:#a94343; }
.activity-mode-button.session-end:hover { color:#ff8585; border-color:#e06b6b; }
.activity-mode-button.session-refresh { color:var(--muted); }
.activity-mode-button.session-action:disabled { opacity:.4; }
.activity-mode-button.session-action { width:42px; height:42px; min-width:42px; flex:0 0 42px; padding:0; display:inline-flex; align-items:center; justify-content:center; line-height:1; }
.activity-mode-button.session-action svg { width:20px; height:20px; flex:0 0 20px; }
.dual-can-grid-panel{border:1px solid var(--line);border-radius:12px;padding:12px;margin:12px 0;background:var(--surface)}
.dual-can-grid-panel .panel-head{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}
.activity-grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(76px,1fr)); gap:8px; margin-top:12px; }
.activity-grid.compact { grid-template-columns:repeat(auto-fill,minmax(31px,1fr)); gap:5px; }
.grid-squircle { min-width:0; aspect-ratio:1.12; display:flex; align-items:center; justify-content:center; border:1px solid var(--line); border-radius:12px; background:var(--surface-raised); color:var(--text); font-size:12px; font-weight:750; font-variant-numeric:tabular-nums; overflow:hidden; }
.activity-grid.compact .grid-squircle { aspect-ratio:1; border-radius:8px; }
.grid-squircle.is-live { background:#f28c28; border-color:#ffad55; color:#151515; box-shadow:0 0 0 2px rgba(242,140,40,.2); }
.grid-squircle.mscan-grid-item.is-live { background:#35d6c2; border-color:#8affef; color:#062c2a; box-shadow:0 0 0 2px rgba(53,214,194,.28); animation:mscan-aqua-flash .8s ease-out; }
@keyframes mscan-aqua-flash { 0% { background:#a0fff3; border-color:#d1fff9; box-shadow:0 0 0 3px rgba(53,214,194,.6),0 0 18px rgba(53,214,194,.75); } 100% { background:#35d6c2; border-color:#8affef; box-shadow:0 0 0 2px rgba(53,214,194,.28); } }
.grid-squircle.has-reactivated { background:#f5d76e; border-color:#b88a16; color:#29220d; box-shadow:0 0 0 2px rgba(245,215,110,.28); }
.field-hidden,.field-reactivated { display:inline-block; margin:6px 8px 4px 0; padding:3px 7px; border-radius:6px; font-size:12px; }
.field-hidden { background:var(--surface-raised); color:var(--muted); border:1px solid var(--line); }
.field-collapsed { opacity:.72; border-style:dashed; }
.field-reactivated { background:#f5d76e; color:#29220d; border:1px solid #b88a16; font-weight:700; }
.grid-squircle:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
@media(max-width:900px) {
  main { width:min(100% - 36px,1160px); }
  .grid { grid-template-columns:repeat(2,minmax(0,1fr)); }
  .activity-workspace { grid-template-columns:minmax(230px,.8fr) minmax(0,1.2fr); }
  .bit-grid { grid-template-columns:repeat(4,minmax(0,1fr)); }
}
@media(max-width:680px) {
  :root { --topbar-height:58px; }
  .site-top { position:sticky; top:0; backdrop-filter:none; -webkit-backdrop-filter:none; }
  header { min-height:58px; padding:9px 14px; }
  .logo { width:34px; height:34px; flex-basis:34px; border-radius:9px; }
  h1 { font-size:14px; }
  .subtitle { font-size:10px; }
  .header-status { font-size:10px; }
  nav {
    position:fixed; z-index:30; left:0; right:0; bottom:0;
    max-width:none; min-height:60px; padding:5px 8px calc(5px + env(safe-area-inset-bottom));
    display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:4px;
    border-top:1px solid var(--line); background:rgba(17,23,29,.97);
    backdrop-filter:blur(18px); -webkit-backdrop-filter:blur(18px);
  }
  nav button {
    min-width:0; min-height:48px; padding:7px 4px;
    display:flex; align-items:center; justify-content:center;
    border:1px solid transparent; border-radius:8px; font-size:11px;
    white-space:normal; text-align:center;
  }
  nav button.active { border-color:#315e56; background:#1a302d; }
  main { width:calc(100% - 28px); padding:20px 0 calc(92px + env(safe-area-inset-bottom)); }
  h2 { font-size:23px; }
  .intro { margin-bottom:18px; font-size:13px; }
  .grid { gap:9px; }
  .card { padding:13px; border-radius:10px; }
  .metric-value { margin-top:7px; font-size:21px; }
  .panel { border-radius:10px; }
  .panel-head { padding:12px 13px; }
  .panel-body { padding:13px; }
  .status-row { gap:12px; font-size:12px; }
  .status-row span:last-child { max-width:58%; }
  .signal-activity-toolbar { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px; }
  .signal-activity-toolbar > * { min-width:0; width:100%; }
  .signal-activity-toolbar select { grid-column:1/-1; }
  .signal-activity-toolbar #manual-session-status { grid-column:1/-1; }
  #signal-activity .session-panel > .panel-body > .signal-activity-toolbar {
    display:flex; flex-wrap:wrap; align-items:center; gap:8px;
  }
  #signal-activity .session-panel > .panel-body > .signal-activity-toolbar > * { min-width:0; width:auto; }
  #signal-activity .session-panel > .panel-body > .signal-activity-toolbar .activity-mode-button {
    width:42px; height:42px; min-width:42px; flex:0 0 42px; padding:0;
  }
  #signal-activity .session-panel > .panel-body > .signal-activity-toolbar #manual-session-status { flex:1 0 100%; }
  .signal-activity-filter-button,.action-button { min-height:46px; padding:10px; }
  .activity-tools { display:block; }
  .activity-tools label { width:100%; }
  .activity-workspace { display:block; }
  .activity-workspace[data-mobile-state="list"] .message-inspector { display:none; }
  .activity-workspace[data-mobile-state="detail"] .message-browser { display:none; }
  .message-browser,.message-inspector { border-radius:10px; }
  .message-browser-list { max-height:none; padding:5px; }
  .message-list-item { min-height:70px; padding:11px; }
  .message-inspector-head { padding:12px; }
  .message-inspector-body { padding:11px; }
  .inspector-back { display:inline-flex; min-height:44px; align-items:center; }
  .message-editor-fields { grid-template-columns:1fr; }
  .message-editor-fields label:last-child { grid-column:auto; }
  .byte-card { padding:10px; }
  .bit-grid { grid-template-columns:repeat(4,minmax(0,1fr)); gap:7px; }
  .bit-cell { min-height:100px; padding:9px 7px; }
  .bit-cell .signal-activity-filter-button { min-height:40px; font-size:11px; }
  .discovery-row { gap:9px; }
  .discovery-row .signal-activity-filter-button { flex:0 0 auto; }
  .notice { font-size:12px; }
}
@media(max-width:380px) {
  header { padding-inline:11px; }
  .brand { gap:8px; }
  .header-status { font-size:10px; }
  main { width:calc(100% - 22px); }
  .grid { gap:7px; }
  .card { padding:11px; }
  .metric-label { font-size:10px; letter-spacing:.45px; }
  .metric-value { font-size:19px; }
  .bit-grid { gap:5px; }
  .bit-cell { padding:7px 5px; }
}
@media(orientation:landscape) and (max-height:520px) and (max-width:900px) {
  header { min-height:48px; }
  nav { min-height:52px; }
  nav button { min-height:42px; }
  main { padding-top:14px; }
  .message-browser-list { max-height:calc(100vh - 190px); overflow:auto; }
  .activity-workspace[data-mobile-state="detail"] .message-inspector { max-height:calc(100vh - 175px); overflow:auto; }
}
@media(prefers-reduced-motion:reduce) {
  *,*::before,*::after { scroll-behavior:auto!important; transition:none!important; animation:none!important; }
}

/* Ambient: responsive, restrained glass surfaces. No external assets. */
:root{--bg:#121315;--surface:rgba(255,255,255,.045);--surface-raised:rgba(255,255,255,.075);--surface-inset:#191a1d;--line:rgba(255,255,255,.12);--line-soft:rgba(255,255,255,.075);--text:#f1f0ed;--muted:#a8a7a5;--accent:#ff9252;--accent-strong:#ed783b;--accent-soft:rgba(255,146,82,.12);--blue:#83bff6;--orange:#ff9252;--red:#ef8282;--radius:22px;--radius-sm:12px}
html{background:#121315}
body{background:radial-gradient(ellipse at 88% 0%,rgba(160,108,78,.13),transparent 42%),radial-gradient(ellipse at 0% 40%,rgba(115,125,139,.08),transparent 55%),#121315;background-attachment:fixed;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",system-ui,sans-serif;font-size:14px;letter-spacing:0}
.site-top{background:rgba(18,19,21,.82);border:0;backdrop-filter:blur(18px);-webkit-backdrop-filter:blur(18px)}
header{max-width:1280px;padding:18px 32px;min-height:72px}
.logo{background:none;color:var(--accent);font-size:32px;font-weight:400;width:32px;flex-basis:32px}
h1{font-size:16px;font-weight:600;letter-spacing:-.035em}
.subtitle{display:none}
.header-status{font-size:12px;display:flex;align-items:center;gap:10px}
.header-status .dot{margin:0}
.header-status #clock{color:var(--muted)}
.dot.good{background:#8bd3a1}
nav{justify-content:center;border:0;background:transparent;gap:8px;padding:8px 24px 0}
nav button{border:0;border-radius:999px;font-size:13px;font-weight:500;padding:10px 22px;min-height:44px}
nav button.active{background:rgba(255,255,255,.09);color:var(--text);border:0}
main{width:min(100% - 72px,1200px);padding:48px 0 72px}
h2{font-size:clamp(27px,3vw,40px);font-weight:450;letter-spacing:-.055em}
.eyebrow{font-size:11px;font-weight:550;letter-spacing:.14em;color:var(--muted)}
.intro{font-size:14px;margin:12px 0 28px}
.panel,.card,.message-browser,.message-inspector,.discovery-details,.discovery-group,.dual-can-grid-panel{border-color:var(--line-soft);background:var(--surface);border-radius:var(--radius)}
.panel-head{border-bottom-color:var(--line-soft);padding:18px 22px}
.panel-head strong{font-size:14px;font-weight:550}
.panel-body{padding:22px}
.section-title{font-size:12px;font-weight:500;letter-spacing:.04em;text-transform:none}
.metric-label{text-transform:none;letter-spacing:0;font-size:13px;font-weight:450}
.metric-value{font-weight:500;letter-spacing:-.045em}
.metric-note{font-size:12px;color:var(--muted)}
.action-button,.signal-activity-filter-button,.activity-mode-button{border-color:var(--line-soft);background:var(--surface-raised);border-radius:13px;font-weight:500}
.action-button.primary,.activity-mode-button.active{background:var(--accent-soft);color:var(--accent);border-color:rgba(255,146,82,.35)}
.signal-activity-filter-button:hover,.action-button:hover{background:rgba(255,255,255,.12);border-color:var(--line)}
.message-list-item[aria-pressed="true"]{background:var(--accent-soft);border-color:rgba(255,146,82,.3)}
#dashboard .overview-top{display:flex;justify-content:space-between;align-items:center;gap:16px}
#dashboard .overview-top h2{margin:5px 0 0}
.overview-mode{display:flex;align-items:center;gap:8px;color:var(--muted);font-size:12px;white-space:nowrap}
.overview-mode strong{font-weight:550;color:var(--text)}
.overview-hero{display:grid;grid-template-columns:minmax(0,1.05fr) minmax(0,1fr);gap:clamp(32px,6vw,84px);align-items:center;padding:64px 0 48px}
.odo-block{min-width:0}
.odo-block .metric-label{font-size:15px}
.odo-number{font-size:clamp(44px,6.2vw,86px);line-height:1.12;font-weight:350;letter-spacing:-.065em;font-variant-numeric:tabular-nums;margin:13px 0 12px;white-space:nowrap}
.odo-block .metric-note{font-size:14px}
.traffic-card{min-width:0;background:linear-gradient(145deg,rgba(255,255,255,.075),rgba(255,255,255,.018));border:1px solid var(--line-soft);border-radius:26px;padding:24px 26px}
.traffic-head{display:flex;justify-content:space-between;align-items:baseline;gap:10px}
.traffic-head h3{font-size:15px;font-weight:500}
.traffic-rate{font-size:23px;font-weight:450;font-variant-numeric:tabular-nums;letter-spacing:-.045em}
.traffic-plot{display:block;width:100%;height:126px;margin:18px 0 8px;overflow:visible}
.traffic-axis{display:flex;justify-content:space-between;color:var(--muted);font-size:11px}
.overview-status{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));border:1px solid var(--line-soft);border-radius:24px;background:var(--surface);padding:22px 0;margin:0 0 44px}
.overview-status>div{padding:0 24px;min-width:0}
.overview-status>div+div{border-left:1px solid var(--line-soft)}
.overview-status .metric-value{font-size:20px;margin:7px 0 4px}
.overview-totals{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:24px;margin:0 0 40px}
.overview-totals>div{padding:0 0 20px;border-bottom:1px solid var(--line-soft);min-width:0}
.overview-totals .metric-value{font-size:clamp(22px,3vw,32px)}
.overview-detail{border-top:1px solid var(--line-soft);padding-top:12px}
.overview-detail summary{cursor:pointer;color:var(--muted);padding:13px 0;font-size:13px}
.overview-detail .status-row{max-width:740px}
.overview-detail a{display:inline-block;padding:10px 0}
#signal-activity .session-panel{border:0;background:transparent;overflow:visible}
#signal-activity .session-panel>.panel-body{padding:0}
#signal-activity .dual-can-grid-panel{padding:18px;margin:20px 0}
#signal-activity .dual-can-grid-panel .panel-head{padding:0 0 14px}
#signal-activity .activity-grid{gap:8px}
#signal-activity .activity-grid.compact{gap:5px}
#discoveries .discoveries-panel{background:transparent;border:0}
#discoveries .discoveries-panel>.panel-head{padding-inline:0}
#discoveries .discoveries-panel>.panel-body{padding-inline:0}
.discovery-row{padding:18px 0}
input,select,textarea{border-color:var(--line);border-radius:13px}
footer{font-size:11px;color:var(--muted);margin-top:48px}
@media(max-width:900px){main{width:calc(100% - 48px);padding-top:36px}.overview-hero{gap:28px;padding:48px 0 36px}.odo-number{font-size:clamp(36px,6vw,68px)}.traffic-card{padding:20px}.overview-status>div{padding:0 18px}}
@media(max-width:680px){header{padding:14px 20px;min-height:58px}.header-status{font-size:11px}.header-status #clock{display:none}.logo{width:26px;flex-basis:26px;font-size:26px}h1{font-size:15px}nav{padding:7px 12px calc(7px + env(safe-area-inset-bottom));background:rgba(20,21,23,.91);border-top:1px solid var(--line-soft);gap:4px;justify-content:stretch}nav button{padding:8px 5px;font-size:12px;border-radius:15px;min-height:48px}nav button.active{background:rgba(255,255,255,.095);color:var(--text);border:0}main{width:calc(100% - 40px);padding:30px 0 calc(100px + env(safe-area-inset-bottom))}h2{font-size:31px}.overview-hero{grid-template-columns:1fr;gap:30px;padding:40px 0 28px}.odo-number{font-size:clamp(42px,11.5vw,72px)}.traffic-card{padding:20px;border-radius:22px}.traffic-plot{height:112px}.overview-status{grid-template-columns:1fr;padding:6px 20px;margin-bottom:32px;border-radius:22px}.overview-status>div{padding:16px 0}.overview-status>div+div{border-left:0;border-top:1px solid var(--line-soft)}.overview-status .metric-value{font-size:21px}.overview-totals{grid-template-columns:repeat(2,minmax(0,1fr));gap:20px;margin-bottom:24px}.overview-totals>div{padding-bottom:14px}.overview-totals .metric-value{font-size:25px}.panel-body{padding:16px}.panel-head{padding:15px 16px}input,select,textarea{font-size:16px}#signal-activity .dual-can-grid-panel{padding:12px}#signal-activity .activity-grid{gap:6px}.overview-mode{font-size:11px}}
@media(max-width:360px){main{width:calc(100% - 32px)}header{padding-inline:16px}.odo-number{font-size:41px}.overview-top{flex-wrap:wrap}}
@media(orientation:landscape) and (max-height:520px) and (max-width:1000px){main{padding-top:24px}.overview-hero{padding:24px 0;gap:24px}.traffic-plot{height:85px}}

/* Studio layout: one atmospheric canvas, floating glass, three responsive compositions. */
:root{--bg:#111215;--text:#f6f3ef;--muted:#b4b0ac;--line:rgba(255,255,255,.14);--line-soft:rgba(255,255,255,.08);--surface:rgba(255,255,255,.045);--surface-raised:rgba(255,255,255,.085);--surface-inset:rgba(10,11,13,.72);--accent:#ff8b48;--radius:24px}
html{background:#111215;-webkit-text-size-adjust:100%}
body{isolation:isolate;background:#111215;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;line-height:1.45}
body::before{content:"";position:fixed;inset:0;z-index:-1;pointer-events:none;background:radial-gradient(ellipse at 82% 7%,rgba(160,116,96,.27),transparent 45%),radial-gradient(ellipse at 15% 66%,rgba(100,111,127,.21),transparent 48%),radial-gradient(ellipse at 86% 90%,rgba(185,87,37,.13),transparent 42%),linear-gradient(148deg,#24262c 0%,#15161a 34%,#111215 66%,#25221f 100%)}
body::after{content:"";position:fixed;z-index:-1;pointer-events:none;width:140vw;height:95vh;right:-55vw;top:12vh;transform:rotate(-28deg);border-radius:48%;background:linear-gradient(160deg,rgba(11,12,14,.83),rgba(16,16,18,.22));box-shadow:-12px -3px 40px rgba(242,151,100,.12),inset 1px 2px 2px rgba(255,225,208,.075)}
.site-top{background:rgba(17,18,21,.52);border:0;backdrop-filter:blur(22px);-webkit-backdrop-filter:blur(22px)}
header{min-height:62px;padding:12px 32px}.brand{gap:10px}.logo svg{width:30px;height:30px}.header-status{gap:8px;font-size:11px}
nav{position:sticky;top:62px;z-index:21;width:max-content;max-width:calc(100% - 36px);margin:10px auto 0;padding:5px;gap:3px;border:1px solid rgba(255,255,255,.12);border-radius:999px;background:rgba(32,32,36,.64);backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px);box-shadow:0 8px 30px rgba(0,0,0,.17)}
nav button{display:flex;align-items:center;justify-content:center;gap:8px;min-height:40px;padding:8px 18px;border-radius:999px;font-weight:500}
nav button svg{width:17px;height:17px;flex:none}
nav button.active{color:var(--text);background:linear-gradient(145deg,rgba(255,255,255,.16),rgba(255,255,255,.065));box-shadow:inset 0 1px 0 rgba(255,255,255,.12)}
main{width:min(100% - 80px,1100px);padding:42px 0 40px}
h2{font-weight:450;letter-spacing:-.05em;font-size:clamp(28px,3vw,40px)}
#dashboard .overview-top{margin:0 0 24px}
.overview-hero{grid-template-columns:minmax(0,1.22fr) minmax(0,1fr);padding:0;gap:18px;align-items:stretch;margin-bottom:18px}
.glass{position:relative;border:1px solid rgba(255,255,255,.15);border-top-color:rgba(255,255,255,.23);background:linear-gradient(145deg,rgba(255,255,255,.105),rgba(255,255,255,.025) 65%);box-shadow:inset 0 1px 0 rgba(255,255,255,.035),0 12px 32px rgba(0,0,0,.13);backdrop-filter:blur(18px);-webkit-backdrop-filter:blur(18px)}
.odo-block{border-radius:28px;padding:34px 30px;display:flex;flex-direction:column;justify-content:center;min-height:220px;background:radial-gradient(ellipse at 100% 100%,rgba(255,139,72,.11),transparent 65%),linear-gradient(145deg,rgba(255,255,255,.105),rgba(255,255,255,.025))}
.odo-block .metric-label{font-size:13px;color:#d3ceca}.odo-number{font-size:clamp(39px,5.35vw,75px);font-weight:300;letter-spacing:-.055em;margin:14px 0 8px;line-height:1.1}.odo-block .metric-note{font-size:12px}
.traffic-card{padding:22px;border-radius:28px;min-height:220px}
.traffic-head h3{font-weight:500;font-size:14px}.traffic-rate{font-size:24px;font-weight:350}
.traffic-plot{height:112px;margin:13px 0 6px}
.overview-status{grid-template-columns:repeat(3,minmax(0,1fr));padding:17px 0;margin:0 0 28px;border-radius:24px}
.overview-status>div{padding:0 22px}.overview-status .metric-value{font-size:19px;font-weight:450;margin:5px 0 2px}
.overview-status .metric-note{font-size:11px}.overview-totals{gap:12px;margin:0 0 20px}
.overview-totals>div{border:0;padding:15px 0}.overview-totals .metric-value{font-size:clamp(21px,3vw,32px);font-weight:350;letter-spacing:-.045em}
.overview-detail{padding-top:4px}footer{margin-top:24px;font-size:10px;opacity:.8}
#signal-activity .activity-title{margin:0 0 20px}
#signal-activity .session-panel>.panel-body>.signal-activity-toolbar{display:flex;gap:9px;align-items:center;flex-wrap:wrap;margin:0 0 8px}
#signal-activity .activity-mode-switch{padding:4px;background:rgba(0,0,0,.18);border:1px solid var(--line-soft);border-radius:17px;gap:3px}
#signal-activity .activity-mode-switch .activity-mode-button{border:0;background:transparent;border-radius:12px}
#signal-activity .activity-mode-switch .activity-mode-button.active{background:var(--accent-soft);color:var(--accent)}
#signal-activity .activity-mode-button.session-action{border-radius:50%;height:44px;width:44px;min-width:44px;flex:0 0 44px;overflow:hidden;font-size:0}
#signal-activity .activity-mode-button.session-start{background:rgba(99,207,152,.12);color:#8bdfa9;border:1px solid rgba(99,207,152,.3)}
#signal-activity .activity-mode-button.session-end{background:rgba(239,111,111,.10);color:#ed9494;border:1px solid rgba(239,111,111,.3)}
#signal-activity #manual-session-status{flex:1 0 100%;font-size:12px}
#signal-activity #manual-network-status{flex:1 0 100%;font-size:11px}
#signal-activity #manual-session-summary{font-size:12px;margin:6px 0!important}
#signal-activity .dual-can-grid-panel{background:linear-gradient(145deg,rgba(255,255,255,.075),rgba(255,255,255,.025));border:1px solid var(--line-soft);padding:16px;border-radius:22px}
#signal-activity .dual-can-grid-panel .panel-head{align-items:flex-start;flex-wrap:wrap;gap:5px}
#signal-activity .dual-can-grid-panel .panel-head .metric-note{font-size:11px;overflow-wrap:anywhere}
#signal-activity #manual-grid-workspace>.signal-activity-toolbar{display:flex;flex-wrap:wrap;gap:7px;margin:16px 0}
#signal-activity #manual-grid-workspace>.signal-activity-toolbar>button{width:auto;flex:0 1 auto;min-height:40px;padding:8px 12px;font-size:12px;border-radius:999px;background:rgba(255,255,255,.065)}
#discoveries .discoveries-panel>.panel-head{border:0;padding:6px 0 14px}
#discoveries .discoveries-panel>.panel-body{padding:0}
#discoveries .placeholder{background:transparent;border:0;text-align:center;padding:44px 16px;color:var(--muted);font-size:13px}
#discoveries .placeholder strong{font-size:20px;font-weight:450;margin-bottom:10px}
#discoveries input{background:rgba(255,255,255,.045);border:1px solid var(--line);border-radius:16px}
@media(max-width:900px){main{width:calc(100% - 48px);padding-top:28px}.overview-hero{gap:12px}.odo-block{padding:24px}.traffic-card{padding:18px}.odo-number{font-size:clamp(35px,5.8vw,64px)}}
@media(max-width:680px){
 header{min-height:54px;padding:10px 20px}.logo svg{width:25px;height:25px}
 nav{position:fixed;top:auto;bottom:max(10px,env(safe-area-inset-bottom));left:12px;right:12px;width:auto;max-width:none;margin:0;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));padding:5px;background:rgba(30,30,34,.74);border:1px solid var(--line);border-radius:24px}
 nav button{flex-direction:column;gap:3px;padding:7px 2px;min-height:49px;font-size:10px;border-radius:19px}nav button svg{width:18px;height:18px}
 main{width:calc(100% - 36px);padding:20px 0 calc(88px + env(safe-area-inset-bottom))}
 h2{font-size:29px}#dashboard .overview-top{margin-bottom:16px}.eyebrow{font-size:10px}
 .overview-hero{grid-template-columns:1fr;gap:12px;margin-bottom:12px}
 .odo-block{padding:23px 22px;min-height:154px;border-radius:25px}
 .odo-number{font-size:clamp(41px,11vw,58px);margin:9px 0 6px}
 .traffic-card{padding:16px 20px;min-height:0;border-radius:25px}
 .traffic-plot{height:75px;margin:8px 0 4px}
 .overview-status{grid-template-columns:repeat(3,minmax(0,1fr));padding:13px 0;margin:0 0 16px;border-radius:22px}
 .overview-status>div{padding:0 10px}.overview-status>div+div{border-top:0;border-left:1px solid var(--line-soft)}
 .overview-status .metric-label{font-size:10px}.overview-status .metric-value{font-size:15px;letter-spacing:-.025em;overflow-wrap:anywhere}.overview-status .metric-note{display:none}
 .overview-totals{grid-template-columns:minmax(0,1.45fr) minmax(0,.8fr) minmax(0,.75fr);gap:8px;margin:0 0 8px}
 .overview-totals>div{padding:8px 0}.overview-totals .metric-label{font-size:10px}.overview-totals .metric-value{font-size:clamp(16px,4.6vw,22px);letter-spacing:-.035em;overflow-wrap:anywhere}
 .overview-detail summary{font-size:12px}footer{margin-top:20px}
 #signal-activity .activity-title{margin-bottom:16px}
 #signal-activity #manual-grid-workspace>.signal-activity-toolbar>button{font-size:11px;padding:7px 9px}
 #discoveries .placeholder{padding:32px 14px}
}
@media(orientation:landscape) and (max-height:550px) and (max-width:1100px){
 .site-top{position:relative}header{min-height:45px;padding:7px 24px}
 nav{position:sticky;top:0;bottom:auto;left:auto;right:auto;display:flex;width:max-content;margin:0 auto;padding:3px;gap:2px;max-width:calc(100% - 28px);border-radius:999px}
 nav button{min-height:32px;flex-direction:row;font-size:11px;padding:5px 13px;gap:6px}nav button svg{width:15px;height:15px}
 main{width:calc(100% - 48px);padding:14px 0 24px}
 #dashboard .overview-top{margin-bottom:12px}h2{font-size:26px}
 .overview-hero{grid-template-columns:minmax(0,1.2fr) minmax(0,1fr);gap:12px;margin-bottom:12px}
 .odo-block,.traffic-card{min-height:132px;padding:15px 20px;border-radius:22px}
 .odo-number{font-size:clamp(34px,5.7vw,52px);margin:6px 0}
 .traffic-plot{height:61px;margin:5px 0}
 .overview-status{grid-template-columns:repeat(3,minmax(0,1fr));padding:12px 0;margin-bottom:10px}
 .overview-status>div{padding:0 16px}.overview-status>div+div{border-top:0;border-left:1px solid var(--line-soft)}
 .overview-status .metric-note{display:none}.overview-status .metric-value{font-size:16px}
 .overview-totals{grid-template-columns:repeat(3,minmax(0,1fr));margin-bottom:8px}.overview-totals>div{padding:6px 0}
 .overview-totals .metric-value{font-size:21px}
}
@media(prefers-reduced-motion:reduce){body::before,body::after{animation:none}}

.diagnostic-lab{margin:24px 0;padding:0;border:0;background:transparent}
.diagnostic-lab>summary{padding:8px 0}
.diagnostic-lab>summary::-webkit-details-marker{display:none}
#diagnostic-candidates{display:grid;grid-template-columns:minmax(0,1fr);gap:20px;align-items:start}
@media(min-width:1100px){#diagnostic-candidates{grid-template-columns:repeat(2,minmax(0,1fr));gap:24px}}
.diagnostic-lab>summary{cursor:pointer;font-size:16px;font-weight:500;list-style:none;display:flex;justify-content:space-between;gap:12px;align-items:center}
.diagnostic-lab>summary::after{content:"+";font-size:22px;color:var(--accent)}
.diagnostic-lab[open]>summary::after{content:"−"}
.diagnostic-lab>p{max-width:680px;margin:14px 0 22px}
.diagnostic-group{min-width:0;margin:0;padding:22px 24px 10px;border:1px solid rgba(255,255,255,.14);border-top-color:rgba(255,255,255,.22);border-radius:24px;background:linear-gradient(145deg,rgba(255,255,255,.095),rgba(255,255,255,.025) 75%);box-shadow:inset 0 1px 0 rgba(255,255,255,.035),0 10px 28px rgba(0,0,0,.12);backdrop-filter:blur(18px);-webkit-backdrop-filter:blur(18px)}
.diagnostic-group .diagnostic-row:last-child{padding-bottom:12px}
.diagnostic-group h3{font-weight:500;font-size:13px;color:var(--muted);margin:18px 0 8px}
.diagnostic-group .diagnostic-group-heading{display:flex;align-items:center;gap:10px;font-size:16px;margin:0 0 18px;color:var(--text)}
.diagnostic-group-heading svg{width:23px;height:23px;flex:0 0 23px;color:var(--accent)}
.diagnostic-row{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:13px 0;border-top:1px solid var(--line-soft)}
.diagnostic-row strong{font-size:14px;font-weight:500;display:block}
.diagnostic-row .metric-note{overflow-wrap:anywhere}
.diagnostic-actions{display:flex;gap:6px;align-items:center;flex-wrap:wrap;justify-content:flex-end}
.diagnostic-actions button{min-height:42px;padding:8px 12px;border:1px solid var(--line);border-radius:13px;background:var(--surface-raised);color:var(--text);font-size:12px}
.diagnostic-actions button:disabled{opacity:.4}
.diagnostic-visibility{display:flex;align-items:center;gap:5px;font-size:12px;color:var(--muted)}
.diagnostic-visibility input{width:18px;height:18px;min-height:0;margin:0;accent-color:var(--accent)}
#diagnostic-overview{margin:8px 0 26px}#diagnostic-overview h3{font-size:15px;font-weight:500}
.diagnostic-overview-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(150px,100%),1fr));gap:16px 22px;margin:16px 0}
.diagnostic-overview-value{font-size:26px;letter-spacing:-.045em;font-variant-numeric:tabular-nums;font-weight:350}
@media(max-width:680px){.diagnostic-lab{padding:0}#diagnostic-candidates{gap:16px}.diagnostic-group{padding:18px 18px 6px;border-radius:22px}.diagnostic-row{grid-template-columns:1fr}.diagnostic-actions{justify-content:flex-start}.diagnostic-overview-grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
.parking-panel{margin:20px 0;padding:20px 24px;border-radius:24px}
.parking-head{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}
.parking-head h3{font-size:16px;font-weight:500;margin:0}
.parking-body{max-width:390px;margin:12px auto 0}
.parking-body svg{display:block;width:100%;height:auto;max-height:340px}
.parking-values{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:6px;text-align:center}
.parking-values strong{display:block;font-size:19px;font-weight:500;font-variant-numeric:tabular-nums}
.parking-values small{font-size:11px;color:var(--muted)}
.parking-panel .parking-note{margin:14px 0 0;font-size:11px;line-height:1.5}
@media(max-width:680px){.parking-panel{padding:16px}.parking-values strong{font-size:16px}}
@media(max-width:680px){nav{grid-template-columns:repeat(4,minmax(0,1fr))}}
.calibration-panel{padding:20px;margin:16px 0;border-radius:24px}
.calibration-panel h3{font-weight:500;font-size:16px;margin:0 0 12px}
.cal-large{font-size:42px;letter-spacing:-.04em;margin:16px 0;font-variant-numeric:tabular-nums}
.cal-track{height:18px;background:rgba(255,255,255,.08);border-radius:12px;overflow:hidden}
#cal-fill{height:100%;width:0;background:#63c7e5;border-radius:12px;transition:width .12s}
.cal-scale{display:flex;justify-content:space-between;font-size:11px;color:var(--muted);margin-top:6px}
.cal-sample{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:12px 0;border-top:1px solid var(--line-soft)}
.cal-sample input{width:100px;min-width:0}.cal-sample span{flex:1;min-width:70px}
.calibration-panel button{min-height:44px}.calibration-panel button:disabled{opacity:.45}
#cal-plot{display:block;width:100%;max-width:420px;margin:auto}
#cal-feedback{position:sticky;bottom:85px;background:var(--surface);padding:8px;border-radius:10px}
</style>
</head>
<body>
<div class="site-top">
<header>
  <div class="brand">
    <div class="logo" aria-hidden="true"><svg viewBox="0 0 32 32" fill="none"><path d="M3 18h7l5-10 5 16 4-8h5" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/></svg></div>
    <div><h1>CAN Intelligence</h1><div class="subtitle">Transit CAN discovery system</div></div>
  </div>
  <div class="header-status" id="system-header-status" role="status" aria-live="polite"><span class="dot" id="system-status-dot"></span><span id="odometer-header">Waiting</span><span id="clock">Connecting…</span></div>
</header>
</div>
<nav aria-label="Primary navigation">
  <button class="active" data-view="dashboard" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 10.5 12 3l9 7.5V21h-6v-7H9v7H3z"/></svg><span>Overview</span></button>
  <button data-view="signal-activity" aria-current="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 12h4l3-8 5 16 3-8h5"/></svg><span>Signal Activity</span></button>
  <button data-view="discoveries" aria-current="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m12 3 9 5-9 5-9-5 9-5Zm-9 9 9 5 9-5M3 16l9 5 9-5"/></svg><span>Discoveries</span></button>
  <button data-view="parking-calibration" aria-current="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" aria-hidden="true"><path d="M4 5h16v14H4zM8 5v5m4-5v3m4-3v5"/></svg><span>Parking</span></button>
</nav>
<main>
  <section id="dashboard">
    <div class="overview-top">
      <div><div class="eyebrow">Ford Transit · 2014</div><h2>Overview</h2></div>
      <div class="overview-mode"><span class="dot" id="overview-mode-dot"></span><strong id="selected-mode">Checking</strong><span>·</span><span id="refresh-state">Connecting</span></div>
    </div>
    <div class="overview-hero">
      <div class="odo-block glass">
        <div class="metric-label">Odometer</div>
        <div class="odo-number" id="live-odometer">—</div>
        <div class="metric-note" id="live-odometer-note">Waiting for live HS-CAN 0x342</div>
      </div>
      <div class="traffic-card glass">
        <div class="traffic-head"><h3>Live received traffic</h3><span class="traffic-rate" id="traffic-rate">—</span></div>
        <svg class="traffic-plot" viewBox="0 0 360 126" preserveAspectRatio="none" role="img" aria-label="Received frames per second over recent samples">
          <defs><linearGradient id="traffic-fill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#ff9252" stop-opacity=".25"/><stop offset="100%" stop-color="#ff9252" stop-opacity="0"/></linearGradient></defs>
          <path d="M0 30H360M0 70H360M0 110H360" stroke="rgba(255,255,255,.07)" fill="none"/>
          <path id="traffic-area" fill="url(#traffic-fill)"/>
          <path id="traffic-line" stroke="#ff9252" stroke-width="2" fill="none" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"/>
        </svg>
        <div class="traffic-axis"><span id="traffic-window">Collecting samples</span><span>Now · frames/s</span></div>
      </div>
    </div>
    <div class="overview-status glass">
      <div><div class="metric-label">Receiver</div><div class="metric-value" id="receiver-status">Checking</div><div class="metric-note" id="recording-state">Recording paused</div></div>
      <div><div class="metric-label">Capture source</div><div class="metric-value" id="selected-capture-source">—</div><div class="metric-note" id="interface-note">Checking interface</div></div>
      <div><div class="metric-label">USB adapter</div><div class="metric-value" id="adapter">Checking</div><div class="metric-note" id="adapter-note">CANable V2</div></div>
    </div>
    <div class="overview-totals">
      <div><div class="metric-label">Recorded frames</div><div class="metric-value" id="frames">—</div></div>
      <div><div class="metric-label">Known CAN IDs</div><div class="metric-value" id="messages">—</div></div>
      <div><div class="metric-label">Discoveries</div><div class="metric-value" id="manual-overview-discoveries">—</div></div>
    </div>
    <div class="parking-panel glass" id="parking-panel">
      <div class="parking-head"><h3>Rear parking aid</h3><span class="metric-note" id="parking-state">Waiting for data</span></div>
      <div class="parking-body">
        <svg viewBox="0 0 365 320" role="img" aria-label="Top-down Transit with four rear proximity indicators">
          <defs><linearGradient id="parking-body-fill" x1="0" y1="0" x2="1" y2="1"><stop stop-color="#bfc5cb"/><stop offset="1" stop-color="#737c87"/></linearGradient></defs>
          <rect x="74" y="38" width="217" height="199" rx="22" fill="#090b0e" opacity=".45"/>
          <path d="M92 13 Q182 0 273 13 Q290 20 290 46 L290 218 Q290 234 275 235 H90 Q75 234 75 218 V46 Q75 20 92 13Z" fill="url(#parking-body-fill)" stroke="#d3d8dc" stroke-width=".8" transform="translate(74 0) scale(.6 1)"/>
          <rect x="111" y="42" width="143" height="184" rx="15" fill="url(#parking-body-fill)" stroke="#cbd0d5"/>
          <path d="M125 43 Q182 28 240 43 L246 65 Q182 55 119 65Z" fill="#293641"/>
          <path d="M118 71L130 80V101L118 94Z M247 71L235 80V101L247 94Z" fill="#303b46"/>
          <rect x="99" y="74" width="16" height="8" rx="3" fill="#929ba7"/><rect x="250" y="74" width="16" height="8" rx="3" fill="#929ba7"/>
          <rect x="126" y="84" width="113" height="127" rx="9" fill="#b5bbc2" stroke="#c7cdd3"/>
          <path d="M143 94V200M162 94V200M182 94V200M202 94V200M221 94V200" stroke="#828a95" opacity=".5"/>
          <path d="M182 211V229M118 217H247" stroke="#656e79"/>
          <rect x="113" y="207" width="8" height="17" rx="2" fill="#c66d60"/><rect x="244" y="207" width="8" height="17" rx="2" fill="#c66d60"/>
          <rect x="110" y="229" width="145" height="6" rx="3" fill="#424850"/>
          <path id="park-bar-0-0" d="M65 246 Q85 255 105 246" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-0-1" d="M63.6 259 Q85 268 106.4 259" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-0-2" d="M62.2 272 Q85 281 107.8 272" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-0-3" d="M60.8 285 Q85 294 109.2 285" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-0-4" d="M59.4 298 Q85 307 110.6 298" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-1-0" d="M130 246 Q150 255 170 246" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-1-1" d="M128.6 259 Q150 268 171.4 259" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-1-2" d="M127.2 272 Q150 281 172.8 272" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-1-3" d="M125.8 285 Q150 294 174.2 285" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-1-4" d="M124.4 298 Q150 307 175.6 298" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-2-0" d="M195 246 Q215 255 235 246" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-2-1" d="M193.6 259 Q215 268 236.4 259" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-2-2" d="M192.2 272 Q215 281 237.8 272" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-2-3" d="M190.8 285 Q215 294 239.2 285" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-2-4" d="M189.4 298 Q215 307 240.6 298" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-3-0" d="M260 246 Q280 255 300 246" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-3-1" d="M258.6 259 Q280 268 301.4 259" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-3-2" d="M257.2 272 Q280 281 302.8 272" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-3-3" d="M255.8 285 Q280 294 304.2 285" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/><path id="park-bar-3-4" d="M254.4 298 Q280 307 305.6 298" fill="none" stroke="#8692a0" stroke-opacity=".15" stroke-width="5" stroke-linecap="round"/>
        </svg>
        <div class="parking-values"><div><small>Outer L</small><strong id="park-distance-0">—</strong><small id="park-raw-0">—</small></div><div><small>Inner L</small><strong id="park-distance-1">—</strong><small id="park-raw-1">—</small></div><div><small>Inner R</small><strong id="park-distance-2">—</strong><small id="park-raw-2">—</small></div><div><small>Outer R</small><strong id="park-distance-3">—</strong><small id="park-raw-3">—</small></div></div>
      </div>
      <p class="metric-note parking-note"><span id="parking-distance-method">Uncalibrated estimate</span> · Experimental. Use factory warnings and direct observation. Zero does not establish clearance.</p>
    </div>
    <section id="diagnostic-overview" hidden><h3>Confirmed signals</h3><div id="diagnostic-overview-list" class="diagnostic-overview-grid"></div><p class="metric-note">Last confirmed or manually tested readings · not live</p></section>
    <details class="overview-detail">
      <summary>Technical details</summary>
      <div class="status-row"><span>USB adapter</span><span id="usb-detail">—</span></div>
      <div class="status-row"><span>Linux interface</span><span id="interface">—</span></div>
      <div class="status-row"><span>Interface state</span><span id="can-detail">—</span></div>
      <div class="status-row"><span>Database captures</span><span id="captures">—</span></div>
      <a href="/api/diagnostics/receivers" target="_blank" rel="noopener">Receiver diagnostics ↗</a>
    </details>
  </section>

  <section id="discoveries" hidden>
    
    <h2>Discoveries</h2>
    <details class="diagnostic-lab" id="diagnostic-lab"><summary>Diagnostic testing <span class="metric-note">FORScan candidates</span></summary><p class="metric-note">Park safely, ignition on. Each test sends one read-only PCM request and briefly pauses HS-CAN capture. Nothing is polled automatically. Confirm only if the result matches the vehicle.</p><div id="diagnostic-candidates">Loading…</div></details>
    
    <div class="panel discoveries-panel" style="margin:14px 0">
      <div class="panel-head"><strong>Registered findings</strong><span class="metric-note" id="manual-discovery-count">Loading…</span></div>
      <div class="panel-body">
        <label>Find a discovery<input id="manual-discovery-search" type="search" placeholder="Search names, CAN IDs or categories" autocomplete="off"></label>
        <div id="manual-discovery-list" aria-live="polite"><div class="metric-note">Loading manually registered discoveries…</div></div>
      </div>
    </div>
  </section>

  <section id="signal-activity" hidden>
    <div class="panel session-panel" style="margin-bottom:14px">
      <div class="panel-body">
        
        <h2 class="activity-title">Signal activity</h2>
        
        <div class="signal-activity-toolbar" aria-label="Activity session controls">
          <div class="activity-mode-switch" role="group" aria-label="Activity view">
            <button id="manual-analysis-mode-control" class="activity-mode-button" type="button" aria-label="List view" title="List view" aria-pressed="true">
              <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M9 6h12M9 12h12M9 18h12"/><path d="M3 6h.01M3 12h.01M3 18h.01"/></svg>
            </button>
            <button id="manual-analysis-mode-grid" class="activity-mode-button" type="button" aria-label="Grid view" title="Grid view" aria-pressed="false">
              <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></svg>
            </button>
            <button id="manual-grid-label-toggle" class="activity-mode-button" type="button" aria-label="Compact grid" title="Compact grid" aria-pressed="false">
              <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="3" width="5" height="5" rx="1"/><rect x="10" y="3" width="5" height="5" rx="1"/><rect x="17" y="3" width="4" height="5" rx="1"/><rect x="3" y="10" width="5" height="5" rx="1"/><rect x="10" y="10" width="5" height="5" rx="1"/><rect x="17" y="10" width="4" height="5" rx="1"/><rect x="3" y="17" width="5" height="4" rx="1"/><rect x="10" y="17" width="5" height="4" rx="1"/><rect x="17" y="17" width="4" height="4" rx="1"/></svg>
            </button>
          </div>
          
          
          <button id="manual-session-start" class="activity-mode-button session-action session-start" type="button" aria-label="Start monitoring" title="Start monitoring">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M7 4.5v15l12-7.5z" fill="none"/></svg>
          </button>
          <button id="manual-session-end" class="activity-mode-button session-action session-end" type="button" aria-label="End monitoring" title="End monitoring" disabled>
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linejoin="round" aria-hidden="true"><rect x="5" y="5" width="14" height="14" rx="2"/></svg>
          </button>
          <button id="manual-session-refresh" class="activity-mode-button session-action session-refresh" type="button" aria-label="Refresh activity" title="Refresh activity">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 7v5h-5"/><path d="M4.9 9a8 8 0 0 1 13.3-3L20 12M4 17v-5h5"/><path d="M19.1 15a8 8 0 0 1-13.3 3L4 12"/></svg>
          </button>
          <span id="manual-session-status" class="metric-note">Loading sessions…</span><span id="manual-network-status" class="metric-note">Checking networks…</span>
        </div>
        <div id="manual-session-summary" class="metric-note" style="margin:10px 0" aria-live="polite">Choose or start a session to inspect raw CAN activity.</div>
        <div id="manual-activity-tools" class="activity-tools"><label>Find a CAN message<input id="manual-message-search" type="search" placeholder="Search CAN ID" autocomplete="off"></label><span class="metric-note">Select a message to inspect its bytes and bits.</span></div>
        <div id="manual-activity-list" class="signal-activity-list" aria-live="polite"></div>
        <div id="manual-grid-workspace">
          <div class="signal-activity-toolbar">
            <button id="manual-grid-hide-regular" class="signal-activity-filter-button" type="button">Hide Repeating</button>
            <button id="manual-grid-clear" class="signal-activity-filter-button" type="button">Hide baseline</button>
            <button id="manual-grid-restore" class="signal-activity-filter-button" type="button">Unhide IDs</button>
          </div>
          <section id="manual-hscan-panel" class="dual-can-grid-panel" aria-labelledby="manual-hscan-heading">
            <div class="panel-head"><strong id="manual-hscan-heading">HS-CAN</strong><span id="manual-grid-status-can0" class="metric-note" aria-live="polite">Waiting for HS-CAN receiver…</span></div>
            <div id="manual-grid-can0" class="activity-grid" aria-label="Live HS-CAN message activity"></div>
          </section>
          <section id="manual-mscan-panel" class="dual-can-grid-panel" aria-labelledby="manual-mscan-heading">
            <div class="panel-head"><strong id="manual-mscan-heading">MS-CAN</strong><span id="manual-grid-status-can1" class="metric-note" aria-live="polite">Waiting for MS-CAN receiver…</span></div>
            <div id="manual-grid-can1" class="activity-grid" aria-label="Live MS-CAN message activity"></div>
          </section>
          <section id="manual-vcan-panel" class="dual-can-grid-panel" aria-labelledby="manual-vcan-heading" hidden>
            <div class="panel-head"><strong id="manual-vcan-heading">Virtual CAN</strong><span id="manual-grid-status-vcan0" class="metric-note" aria-live="polite">Waiting for virtual receiver…</span></div>
            <div id="manual-grid-vcan0" class="activity-grid" aria-label="Live virtual CAN message activity"></div>
          </section>
          <div id="manual-grid-detail" class="panel" hidden style="margin-top:12px"><div class="panel-body" id="manual-grid-detail-body"></div></div>
        </div>
        <div style="display:flex;justify-content:flex-end;margin-top:12px">
          <button id="manual-noise-reset" class="signal-activity-filter-button" type="button">Reset all exclusions</button>
        </div>
        <details id="manual-noise-details" style="margin-top:8px">
          <summary>Registered background-noise exclusions</summary>
          <div id="manual-noise-list" class="metric-note" style="margin-top:10px" aria-live="polite">Loading exclusions…</div>
        </details>
      </div>
    </div>
  </section>

  
  <footer><span id="updated">Waiting for first update</span></footer>
<section id="parking-calibration" hidden>
 <div class="overview-top"><div><div class="eyebrow">Rear outer right · HS-CAN 0x22A</div><h2>Parking calibration</h2></div></div>
 <div class="glass calibration-panel">
  <div class="parking-head"><h3>Live proximity</h3><span class="metric-note" id="cal-live-state">Waiting for data</span></div>
  <div id="cal-live-value" class="cal-large">—</div>
  <div class="cal-track" role="meter" aria-label="Raw proximity" aria-valuemin="0" aria-valuemax="31" id="cal-meter"><div id="cal-fill"></div></div>
  <div class="cal-scale"><span>Far</span><span>Near</span></div>
  <p class="metric-note">Park securely, engine off, ignition on and reverse selected. Place an object in front of the outer-right sensor, hold it still, then snapshot the reading.</p>
  <button type="button" id="cal-snapshot" disabled>Snapshot reading</button>
 </div>
 <div class="glass calibration-panel"><h3>Measurements</h3><p class="metric-note">Snapshots are saved immediately. Enter the measured distance in centimetres now or after reconnecting. Repeat at several distances.</p><div id="cal-samples"></div></div>
 <div class="glass calibration-panel"><h3>Calibration curve</h3><p class="metric-note" id="cal-saved">No saved calibration</p><svg id="cal-plot" viewBox="0 0 320 180" role="img" aria-label="Saved distance calibration curve"><path d="M35 8V150H310" stroke="currentColor" opacity=".4" fill="none"/><text x="35" y="170" font-size="10" fill="currentColor">1</text><text x="298" y="170" font-size="10" fill="currentColor">30</text><text x="145" y="177" font-size="10" fill="currentColor">Raw code</text><text x="3" y="12" font-size="10" fill="currentColor">cm</text><g id="cal-plot-data"></g></svg><p class="metric-note">Requires at least three distinct non-saturated readings. The saved curve interpolates between measured codes only. Code 31 may be saturated. Other sensors use this curve provisionally; their individual accuracy is unverified.</p><button type="button" id="cal-save">Calculate &amp; save calibration</button></div>
 <p id="cal-feedback" class="metric-note" role="status" aria-live="polite"></p>
</section>
</main>

<script>
const $ = id => document.getElementById(id);

// Explicit state for the manual Signal Activity workflow.
let manualSelectedSessionID = 0;
let manualSelectedNetwork = 'can0';
let manualNetworkTouched = false;
let manualSelectedSessionStartFrameID = 1;
let manualActivityBusy = false;
let manualActivityPayload = null;
let manualNoiseRecords = [];
let manualDiscoveries = [];
let manualFieldDiscoveries = [];
let manualSessionStatus = '';
let manualActiveSessionID = 0;
let manualSelectedSessionStatus = '';
let manualActivityRequestID = 0;
let manualSelectedMessageKey = '';
let manualMessageFilter = '';
let manualDiscoveryFilter = '';
let manualMessageLastSeen = new Map();
let manualBitLastStates = new Map();
let manualAnalysisMode = "control";
let manualCurrentSessionMode = "control";
let manualGridCursor = 0;
let manualGridMessages = new Map();
const manualGridStates = {
  can0:{sessionID:0,status:"",cursor:0,messages:new Map(),busy:false,timer:null},
  can1:{sessionID:0,status:"",cursor:0,messages:new Map(),busy:false,timer:null},
  vcan0:{sessionID:0,status:"",cursor:0,messages:new Map(),busy:false,timer:null}
};
let manualGridInspectorNetwork = "can0";
let manualGridSelectedMessageKey = "";
let manualGridBusy = false;
let manualGridFilterBusy = false;
let manualGridCompact = false;
let manualGridTimer = null;
let manualGridInspectorRefreshBusy = false;
let manualGridInspectorLastRefresh = 0;
let manualGridInspectorRequest = 0;

// Keep the three primary sections navigable. The controls are rendered in the
// page, but must be wired explicitly because this application has no framework.
document.querySelectorAll('nav [data-view]').forEach(button => {
  button.addEventListener('click', () => {
    const view = button.dataset.view;
    const target = $(view);
    if (!target) return;

    document.querySelectorAll('main > section').forEach(section => {
      section.hidden = section !== target;
    });

    document.querySelectorAll('nav [data-view]').forEach(item => {
      item.classList.toggle('active', item === button);
      item.setAttribute('aria-current', item === button ? 'page' : 'false');
    });
    window.scrollTo({top:0,behavior:'instant'});
  });
});
$('manual-message-search').addEventListener('input',event=>{manualMessageFilter=event.target.value.trim().toLowerCase();renderManualActivity();});
$('manual-discovery-search').addEventListener('input',event=>{manualDiscoveryFilter=event.target.value.trim().toLowerCase();renderManualDiscoveries();});

async function loadActivityPreferences() {
  const preference=await manualJSON("/api/activity-preferences");
  manualAnalysisMode=preference.default_mode==="grid"?"grid":"control";
  try { manualGridCompact=localStorage.getItem("can-grid-compact")==="1"; } catch(error) {}
  renderActivityMode();
}
function renderActivityMode() {
  $("manual-analysis-mode-control").classList.toggle("active",false);
  $("manual-analysis-mode-control").setAttribute("aria-pressed","false");
  $("manual-analysis-mode-grid").classList.toggle("active",true);
  $("manual-analysis-mode-grid").setAttribute("aria-pressed","true");
  $("manual-analysis-mode-control").disabled=true;
  $("manual-analysis-mode-grid").disabled=true;
  $("manual-grid-workspace").hidden=false;
  $("manual-activity-list").hidden=true;
  $("manual-activity-tools").hidden=true;
  $("manual-noise-reset").hidden=false;
  $("manual-noise-details").hidden=false;
  for(const network of ["can0","can1","vcan0"]) { const grid=$("manual-grid-"+network);if(grid)grid.classList.toggle("compact",manualGridCompact); }
  $("manual-grid-label-toggle").setAttribute("aria-label",manualGridCompact?"Show CAN IDs":"Compact grid");
  $("manual-grid-label-toggle").title=manualGridCompact?"Show CAN IDs":"Compact grid";
  $("manual-grid-label-toggle").setAttribute("aria-pressed",String(manualGridCompact));
  $("manual-grid-label-toggle").classList.toggle("active",manualGridCompact);
}
function renderManualGrid(liveKeys=new Set(),network=manualGridInspectorNetwork) {
  const state=manualGridStates[network];if(!state)return;
  const root=$("manual-grid-"+network);if(!root)return;root.replaceChildren();
  root.classList.toggle("compact",manualGridCompact);
  const items=Array.from(state.messages.values()).sort((a,b)=>String(a.first_seen).localeCompare(String(b.first_seen))||Number(a.can_id)-Number(b.can_id)||Number(a.extended)-Number(b.extended));
  for(const item of items) {
    const button=document.createElement("button");button.type="button";button.className="grid-squircle";
    if(network==="can1")button.classList.add("mscan-grid-item");
    button.textContent=manualGridCompact?"":item.can_id_hex;
    button.title=item.can_id_hex+" · "+item.frames+" frames · last seen "+item.last_seen;
    button.setAttribute("aria-label",item.can_id_hex+" "+(network==="can1"?"MS-CAN":"HS-CAN")+" message");
    if(liveKeys.has(item.can_id+":"+(item.extended?1:0)))button.classList.add("is-live");
    if(Number(item.reactivated_fields||0)>0) { button.classList.add("has-reactivated");button.title+=" · "+item.reactivated_fields+" field(s) automatically reinstated"; }
    button.addEventListener("click",()=>showManualGridMessage(item,network));root.appendChild(button);
  }
  setText("manual-grid-status-"+network,items.length+" CAN IDs · cursor "+state.cursor+" · "+(state.status==="active"?"polling live activity":state.status||"no session"));
}
async function pollManualGrid(network,allowDuringFilter=false) {
  const state=manualGridStates[network];if(!state||state.busy||(manualGridFilterBusy&&!allowDuringFilter)||!state.sessionID)return;
  state.busy=true;
  try {
    const requestStarted=performance.now();
    const data=await manualJSON("/api/activity-sessions/grid?session_id="+state.sessionID+"&after_frame_id="+state.cursor);
    const roundTripMS=performance.now()-requestStarted;
    if(state.sessionID!==Number(data.session_id))return;
    state.cursor=Math.max(state.cursor,Number(data.next_frame_id)||0);
    const live=new Set(),previousMessages=state.messages;
    state.messages=new Map();
    for(const item of data.messages||[]) {
      const key=Number(item.can_id)+":"+(item.extended?1:0),previous=previousMessages.get(key);
      if(!previous||Number(item.last_frame_id)>Number(previous.last_frame_id))live.add(key);
      if(Number(item.reactivated_fields||0)>Number(previous?.reactivated_fields||0))live.add(key);
      state.messages.set(key,item);
    }
    renderManualGrid(live,network);
    if(manualGridInspectorNetwork===network){manualGridMessages=state.messages;manualGridCursor=state.cursor;manualSelectedSessionID=state.sessionID;manualSelectedSessionStatus=state.status;refreshManualGridBitCells();}
    const age=Number(data.latest_frame_age_ms);
    setText("manual-grid-status-"+network,state.messages.size+" CAN IDs · "+Number(data.processed_frames||0)+" new frames · "+Math.round(roundTripMS)+" ms round trip · latest frame age "+(age>=0?age+" ms":"not available"));
  } catch(error) { setText("manual-grid-status-"+network,"Live grid update failed: "+error.message); }
  finally { state.busy=false; }
}
function startManualGrid(session,network) {
  const state=manualGridStates[network];if(!state)return;
  const sessionID=Number(session.id||session.session_id||0),status=session.status||"active";
  if(state.sessionID===sessionID&&sessionID>0){
    state.status=status;
    if(status!=="active"&&state.timer){clearInterval(state.timer);state.timer=null;}
    if(status==="active"&&!state.timer)state.timer=setInterval(()=>pollManualGrid(network),250);
    if(manualGridInspectorNetwork===network){
      manualSelectedSessionID=state.sessionID;manualSelectedSessionStatus=state.status;
      manualGridMessages=state.messages;manualGridCursor=state.cursor;
    }
    renderManualGrid(new Set(),network);pollManualGrid(network);return;
  }
  if(state.timer)clearInterval(state.timer);
  state.sessionID=sessionID;state.status=status;
  state.cursor=Math.max(0,Number(session.start_frame_id||session.startFrameID||1)-1);
  state.messages=new Map();
  if(manualGridInspectorNetwork===network){
    manualSelectedSessionID=state.sessionID;manualSelectedSessionStatus=state.status;
    manualGridMessages=state.messages;manualGridCursor=state.cursor;
  }
  $("manual-grid-detail").hidden=true;$("manual-grid-detail").classList.remove("message-inspector-popover");
  renderManualGrid(new Set(),network);pollManualGrid(network);
  if(state.status==="active")state.timer=setInterval(()=>pollManualGrid(network),250);
}

async function saveGridDiscovery(item,startBit,bitLength,button) {
  if(!["completed","interrupted"].includes(manualSelectedSessionStatus))return;
  const container=button.parentElement||button;
  addFieldDiscoveryEditor(container,item,startBit,bitLength);
  button.remove();
}
async function saveGridMessageDiscovery(item,button) {
  const name=window.prompt("Name this CAN message");if(!name||!name.trim())return;
  const category=window.prompt("Category for this discovery","Vehicle control");if(!category||!category.trim())return;
  button.disabled=true;
  try { await manualJSON("/api/discoveries/manual-messages",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({session_id:manualSelectedSessionID,network_id:item.network_id,can_id:item.can_id,extended:item.extended,name:name.trim(),category:category.trim(),description:""})});await refreshManualDiscoveries();button.textContent="Saved to Discoveries"; }
  catch(error) { button.disabled=false;setText("manual-grid-status","Could not save message discovery: "+error.message); }
}
async function applyManualGridFieldFilter(item,startBit,bitLength,action,button) {
  if(!manualSelectedSessionID||(manualSelectedSessionStatus!=="active"&&action==="hide"))return;
  button.disabled=true;
  try {
    await manualJSON("/api/activity-sessions/grid/field-filter",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({session_id:manualSelectedSessionID,can_id:item.can_id,extended:item.extended,start_bit:startBit,bit_length:bitLength,action})});
    await showManualGridMessage(item);
  } catch(error) {
    button.disabled=false;
    setText("manual-grid-status","Could not "+action+" field: "+error.message);
  }
}
async function refreshManualGridBitCells() {
  if(!manualGridSelectedMessageKey||manualGridInspectorRefreshBusy||
    Date.now()-manualGridInspectorLastRefresh<750)return;
  const panel=$("manual-grid-detail");
  if(!panel||panel.hidden)return;
  const selectedKey=manualGridSelectedMessageKey;
  const network=manualGridInspectorNetwork;
  const sessionID=manualSelectedSessionID;
  const requestToken=manualGridInspectorRequest;
  const item=manualGridMessages.get(selectedKey);
  if(!item)return;
  manualGridInspectorRefreshBusy=true;
  manualGridInspectorLastRefresh=Date.now();
  try {
    const data=await manualJSON("/api/activity-sessions/grid/message?session_id="+sessionID+"&can_id="+item.can_id+"&extended="+(item.extended?1:0));
    if(requestToken!==manualGridInspectorRequest||network!==manualGridInspectorNetwork||
      sessionID!==manualSelectedSessionID||selectedKey!==manualGridSelectedMessageKey||panel.hidden)return;
    const filters=new Map((data.field_filters||[]).map(filter=>[filter.start_bit+":"+filter.bit_length,filter]));
    const cells=Array.from(panel.querySelectorAll(".bit-grid-cell"));
    const byBit=new Map(cells.map(cell=>[Number(cell.dataset.startBit),cell]));
    for(const byte of data.message.bytes||[])for(const bit of byte.bits||[]) {
      const cell=byBit.get(Number(bit.start_bit));if(!cell)continue;
      const value=Number(bit.last_value),transitions=Number(bit.transitions)||0;
      const key=[data.message.network_id,data.message.can_id,data.message.extended?1:0,bit.start_bit,1,"little_endian"].join(":");
      const previous=manualBitLastStates.get(key);
      const changed=previous!==undefined&&(previous.value!==value||previous.transitions!==transitions);
      manualBitLastStates.set(key,{value,transitions});
      cell.textContent=String(value);
      const filter=filters.get(bit.start_bit+":1");
      cell.classList.toggle("is-bit-active",transitions>0||!!bit.baseline_changed||(filter&&filter.status==="reactivated"));
      cell.classList.toggle("field-collapsed",!!filter&&filter.status==="hidden");
      if(changed) {
        cell.classList.remove("is-bit-flashing");
        void cell.offsetWidth;
        cell.classList.add("is-bit-flashing");
      }
    }
  } catch(error) {
    setText("manual-grid-status","Could not refresh selected bit activity: "+error.message);
  } finally { manualGridInspectorRefreshBusy=false; }
}
async function showManualGridMessage(item,network=manualGridInspectorNetwork) {
  const state=manualGridStates[network];if(!state||!state.sessionID)return;
  manualGridInspectorNetwork=network;manualSelectedNetwork=network;
  manualSelectedSessionID=state.sessionID;manualSelectedSessionStatus=state.status;
  manualGridMessages=state.messages;manualGridCursor=state.cursor;
  manualGridSelectedMessageKey=Number(item.can_id)+":"+(item.extended?1:0);
  const requestToken=++manualGridInspectorRequest;
  const selectedSessionID=state.sessionID;
  const selectedKey=manualGridSelectedMessageKey;
  const panel=$("manual-grid-detail");const body=$("manual-grid-detail-body");
  panel.hidden=false;panel.classList.add("message-inspector-popover");
  panel.setAttribute("role","presentation");
  if(!panel.dataset.popoverBound){
    panel.dataset.popoverBound="1";
    panel.addEventListener("click",event=>{if(event.target===panel){panel.hidden=true;panel.classList.remove("message-inspector-popover");manualGridInspectorRequest++;manualGridSelectedMessageKey="";}});
  }
  body.textContent="Loading bit activity…";
  try {
    const data=await manualJSON("/api/activity-sessions/grid/message?session_id="+selectedSessionID+"&can_id="+item.can_id+"&extended="+(item.extended?1:0));
    if(requestToken!==manualGridInspectorRequest||network!==manualGridInspectorNetwork||
      selectedSessionID!==manualSelectedSessionID||selectedKey!==manualGridSelectedMessageKey||panel.hidden)return;
    const message=data.message;body.replaceChildren();
    const heading=document.createElement("strong");heading.textContent=item.can_id_hex;
    body.appendChild(heading);
    const close=document.createElement("button");close.type="button";close.className="signal-activity-filter-button message-popover-close";close.textContent="× Close";
    close.addEventListener("click",()=>{panel.hidden=true;panel.classList.remove("message-inspector-popover");manualGridSelectedMessageKey="";});body.appendChild(close);
    const filters=new Map((data.field_filters||[]).map(filter=>[filter.start_bit+":"+filter.bit_length,filter]));
    for(const byte of message.bytes||[]) {
      const row=document.createElement("section");row.className="byte-card";
      const title=document.createElement("strong");title.textContent="Byte "+byte.index;row.appendChild(title);
      const byteFilter=filters.get(byte.start_bit+":8");
      if(byteFilter&&byteFilter.status==="hidden")row.classList.add("field-collapsed");
      const bits=document.createElement("div");bits.className="bit-grid activity-grid compact";
      for(const bit of byte.bits||[]) {
        const filter=filters.get(bit.start_bit+":1");
        const active=Number(bit.transitions)>0||!!bit.baseline_changed||(filter&&filter.status==="reactivated");
        const previous=manualBitLastStates.get([message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,"little_endian"].join(":"));
        const value=Number(bit.last_value);
        const transitions=Number(bit.transitions)||0;
        const changed=previous!==undefined&&(previous.value!==value||previous.transitions!==transitions);
        const key=[message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,"little_endian"].join(":");
        manualBitLastStates.set(key,{value,transitions});
        const cell=document.createElement("button");cell.type="button";
        cell.className="grid-squircle bit-grid-cell";cell.textContent=String(value);
        cell.title="Bit "+bit.start_bit+" · value "+value+" · click to name and save";
        cell.setAttribute("aria-label","Bit "+bit.start_bit+", value "+value+". Define signal");
        cell.dataset.startBit=String(bit.start_bit);
        if(active){cell.classList.add("is-bit-active","is-bit-flashing");}
        if(changed)cell.classList.add("is-bit-flashing");
        if(filter&&filter.status==="hidden")cell.classList.add("field-collapsed");
        cell.addEventListener("click",()=>{
          const existing=row.querySelector(".bit-definition-editor");
          if(existing)existing.remove();
          const editorHost=document.createElement("div");editorHost.className="bit-definition-editor";
          row.appendChild(editorHost);
          addFieldDiscoveryEditor(editorHost,message,bit.start_bit,1);
          const define=editorHost.querySelector("button");
          if(define)define.click();
          editorHost.scrollIntoView?.({block:"nearest",behavior:"smooth"});
        });
        bits.appendChild(cell);
      }
      row.appendChild(bits);body.appendChild(row);
    }
  } catch(error) {
    if(requestToken===manualGridInspectorRequest&&network===manualGridInspectorNetwork&&
      selectedSessionID===manualSelectedSessionID&&selectedKey===manualGridSelectedMessageKey&&!panel.hidden)
      body.textContent="Could not load message detail: "+error.message;
  }
}
async function applyManualGridFilter(action) {
  const network=manualGridInspectorNetwork,state=manualGridStates[network];
  if(!state?.sessionID||(state.status!=="active"&&action!=="restore")||manualGridFilterBusy)return;
  manualGridFilterBusy=true;
  try {
    const names={hide_regular:"identify stable bytes and bits in regularly repeating messages",clear_to_now:"hide the current activity baseline and start a fresh observation window",restore:"unhide all manually hidden CAN IDs, bytes and bits"};
    if(!window.confirm("Are you sure you want to "+names[action]+"? Raw CAN frames will be retained."))return;
    if(action==="hide_regular") {
      while(state.busy)await new Promise(resolve=>setTimeout(resolve,25));
      await pollManualGrid(network,true);
    }
    const result=await manualJSON("/api/activity-sessions/grid/filter",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({session_id:manualSelectedSessionID,action})});
    await pollManualGrid(network,true);
    setText("manual-grid-status-"+network,action==="clear_to_now"?"Baseline hidden through saved frame "+result.boundary_frame_id+". New changes will appear; previous field changes have been reset for monitoring.":action==="hide_regular"?"Hidden "+result.hidden_count+" stable byte/bit fields in regularly repeating messages. Hidden fields remain monitored; raw frames retained.":"Unhid all filtered CAN IDs, bytes and bits. Raw frames retained.");
  } catch(error) { setText("manual-grid-status-"+manualGridInspectorNetwork,"Could not update grid filter: "+error.message); }
  finally { manualGridFilterBusy=false; }
}
async function selectManualAnalysisMode(mode) {
  if(manualActiveSessionID>0)return;
  manualAnalysisMode=mode==="grid"?"grid":"control";
  renderActivityMode();
  try {
    await manualJSON("/api/activity-preferences",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({default_mode:manualAnalysisMode})});
    setText("manual-session-status","Default view saved for subsequent sessions.");
  } catch(error) {
    setText("manual-session-status","Could not save view: "+error.message);
  }
}
$("manual-analysis-mode-control").addEventListener("click",()=>selectManualAnalysisMode("control"));
$("manual-analysis-mode-grid").addEventListener("click",()=>selectManualAnalysisMode("grid"));
$("manual-grid-label-toggle").addEventListener("click",()=>{manualGridCompact=!manualGridCompact;try{localStorage.setItem("can-grid-compact",manualGridCompact?"1":"0");}catch(error){}renderActivityMode();for(const network of ["can0","can1","vcan0"])renderManualGrid(new Set(),network);});
$("manual-grid-hide-regular").addEventListener("click",()=>applyManualGridFilter("hide_regular"));
$("manual-grid-clear").addEventListener("click",()=>applyManualGridFilter("clear_to_now"));
$("manual-grid-restore").addEventListener("click",()=>applyManualGridFilter("restore"));
function setText(id, value) {
  const element = $(id);
  if (element) element.textContent = value;
}

let trafficPrevious = null;
let trafficSamples = [];
let overviewRefreshBusy = false;
function resetTraffic() {
  trafficPrevious = null; trafficSamples = [];
  setText('traffic-rate','—'); setText('traffic-window','Collecting samples');
  $('traffic-line').setAttribute('d',''); $('traffic-area').setAttribute('d','');
}
function updateTraffic(s) {
  const now = performance.now();
  const total = Number(s.live_frames_received);
  if (!Number.isFinite(total) || !s.receiver_running) {resetTraffic();return;}
  if (trafficPrevious && (trafficPrevious.mode !== s.mode || total < trafficPrevious.total || now-trafficPrevious.time > 12000)) resetTraffic();
  if (trafficPrevious) {
    const elapsed = (now-trafficPrevious.time)/1000;
    if(elapsed > 0) trafficSamples.push({time:now,rate:(total-trafficPrevious.total)/elapsed});
  }
  trafficPrevious = {time:now,total,mode:s.mode};
  trafficSamples = trafficSamples.filter(p=>now-p.time<=60000);
  if(!trafficSamples.length)return;
  const latest=trafficSamples[trafficSamples.length-1];
  setText('traffic-rate',Math.round(latest.rate).toLocaleString('en-GB'));
  const max=Math.max(1,...trafficSamples.map(p=>p.rate));
  const first=trafficSamples[0].time;
  const points=trafficSamples.map(p=>[(360-(now-p.time)*360/60000).toFixed(2),(112-p.rate/max*98).toFixed(2)]);
  const line=points.map((p,i)=>(i?'L':'M')+p.join(' ')).join(' ');
  $('traffic-line').setAttribute('d',line);
  $('traffic-area').setAttribute('d',points.length>1?line+' L360 112 L'+points[0][0]+' 112 Z':'');
  setText('traffic-window',points.length>1?'Last '+Math.round((now-first)/1000)+' s · auto scale':'Collecting samples');
}
let diagnosticEntries=[];
let diagnosticBusy=false;
let diagnosticErrors=new Map();
let diagnosticLoaded=false;
function diagnosticNode(tag,cls,text){
  const n=document.createElement(tag);if(cls)n.className=cls;if(text!==undefined)n.textContent=text;return n;
}
function diagnosticValue(e){return e.reading?Number(e.reading.value).toLocaleString('en-GB',{maximumFractionDigits:2})+' '+e.unit:'—';}
function diagnosticWhen(e){return e.reading?new Date(e.reading.at).toLocaleString('en-GB'):'Not tested';}
function renderDiagnosticEntries(){
  const root=$('diagnostic-candidates'),overview=$('diagnostic-overview-list');
  if(!root||!overview)return;
  root.replaceChildren();overview.replaceChildren();
  const groups=new Map();
  for(const e of diagnosticEntries){
    if(!groups.has(e.group)){
      const group=diagnosticNode('div','diagnostic-group');
      const heading=diagnosticNode('h3','diagnostic-group-heading');
      const ns='http://www.w3.org/2000/svg';
      const svg=document.createElementNS(ns,'svg');
      svg.setAttribute('viewBox','0 0 24 24');
      svg.setAttribute('fill','none');
      svg.setAttribute('stroke','currentColor');
      svg.setAttribute('stroke-width','1.6');
      svg.setAttribute('stroke-linecap','round');
      svg.setAttribute('stroke-linejoin','round');
      svg.setAttribute('aria-hidden','true');
      const paths={
        'Engine':['M3 9h3l3-3h7l3 3h2v9h-4l-2-2H9l-3-3H3z','M1 10v5M11 3h5M13.5 3v3','M9 10h6M12 8v4'],
        'Fuel and air':['M3 21V5a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2v16M1 21h15M6 6h5v5H6z','M14 12h2a2 2 0 0 1 2 2v3a2 2 0 0 0 4 0v-6l-4-4'],
        'Exhaust':['M3 15h6l3-3h7a2 2 0 0 1 2 2v3a2 2 0 0 1-2 2h-7l-3-2H3','M10 8c-2-2 2-3 0-5M15 8c-2-2 2-3 0-5M20 8c-2-2 2-3 0-5'],
        'Vehicle and diagnostics':['M4 12l2-6h12l2 6M3 12h18v6H3zM5 18v2M19 18v2','M6 15h2M16 15h2M11 14v2M11 17h.01']
      };
      for(const d of (paths[e.group]||['M4 12h4l3-7 4 14 3-7h2'])){
        const path=document.createElementNS(ns,'path');path.setAttribute('d',d);svg.append(path);
      }
      heading.append(svg,document.createTextNode(e.group));
      group.append(heading);root.append(group);groups.set(e.group,group);
    }
    const row=diagnosticNode('div','diagnostic-row'),info=diagnosticNode('div'),actions=diagnosticNode('div','diagnostic-actions');
    info.append(diagnosticNode('strong','',e.name),diagnosticNode('div','metric-note','PCM · '+e.did.toString(16).toUpperCase()+' · '+(e.saved?'Confirmed':'Candidate')));
    if(e.reading){info.append(diagnosticNode('div','',diagnosticValue(e)),diagnosticNode('div','metric-note',diagnosticWhen(e)+' · '+e.reading.raw));}
    if(diagnosticErrors.has(e.id))info.append(diagnosticNode('div','metric-note',diagnosticErrors.get(e.id)));
    const test=diagnosticNode('button','','Test');test.type='button';test.disabled=diagnosticBusy;test.onclick=()=>diagnosticAction(e,'test',e.overview);actions.append(test);
    const label=diagnosticNode('label','diagnostic-visibility'),check=document.createElement('input');check.type='checkbox';check.checked=e.overview;check.disabled=diagnosticBusy;label.append(check,document.createTextNode('Overview'));
    if(e.saved){check.onchange=()=>diagnosticAction(e,'visibility',check.checked);actions.append(label);}
    else if(e.reading&&!diagnosticErrors.has(e.id)){const save=diagnosticNode('button','','Confirm & save');save.type='button';save.disabled=diagnosticBusy;save.onclick=()=>diagnosticAction(e,'confirm',check.checked);actions.append(label,save);}
    row.append(info,actions);groups.get(e.group).append(row);
    if(e.saved&&e.overview&&e.reading){const cell=diagnosticNode('div');cell.append(diagnosticNode('div','metric-label',e.name),diagnosticNode('div','diagnostic-overview-value',diagnosticValue(e)),diagnosticNode('div','metric-note','Sample · '+diagnosticWhen(e)));overview.append(cell);}
  }
  $('diagnostic-overview').hidden=!overview.children.length;
}
async function loadDiagnosticEntries(){
  try{const res=await fetch('/api/discoveries/diagnostic',{cache:'no-store'});if(!res.ok)throw Error('HTTP '+res.status);diagnosticEntries=await res.json();diagnosticLoaded=true;renderDiagnosticEntries();}
  catch(e){if(!diagnosticLoaded)setText('diagnostic-candidates','Unavailable · '+e.message);}
}
async function diagnosticAction(entry,action,show){
  if(diagnosticBusy)return;
  diagnosticBusy=true;
  diagnosticErrors.delete(entry.id);
  if(action==='test')diagnosticErrors.set(entry.id,'Testing…');
  renderDiagnosticEntries();
  try{
    const res=await fetch('/api/discoveries/diagnostic',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:entry.id,action,overview:show})});
    const result=await res.json();if(!res.ok)throw Error(result.error||'Request failed');
    diagnosticErrors.delete(entry.id);
  }catch(e){diagnosticErrors.set(entry.id,e.message);}
  finally{diagnosticBusy=false;await loadDiagnosticEntries();renderDiagnosticEntries();}
}
$('diagnostic-lab').addEventListener('toggle',()=>{if($('diagnostic-lab').open&&!diagnosticBusy)loadDiagnosticEntries();});
loadDiagnosticEntries();

async function refresh() {
  if(overviewRefreshBusy)return;
  overviewRefreshBusy=true;
  try {
    const response = await fetch('/api/status', {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const s = await response.json();
    const odoMiles = s.odometer_ready ? Math.floor(s.odometer_miles).toLocaleString('en-GB') + ' mi' : '—';
    setText('live-odometer', odoMiles);
    setText('live-odometer-note', s.odometer_ready ? s.odometer_km.toLocaleString('en-GB') + ' km · HS-CAN 0x342 · provisional' : s.odometer_status);
    setText('odometer-header', s.network_type==='virtual'?'HOME':s.receiver_running?'VAN · receiver on':'Receiver waiting');
    updateTraffic(s);

    if($('manual-vcan-panel'))$('manual-vcan-panel').hidden=s.network_type!=='virtual';
    if($('manual-hscan-panel'))$('manual-hscan-panel').hidden=s.network_type==='virtual';
    if($('manual-mscan-panel'))$('manual-mscan-panel').hidden=s.network_type==='virtual';
    setText('selected-mode',s.network_type==='virtual'?'HOME':s.network_type==='physical'?'VAN':'Unavailable');
    setText('selected-capture-source',s.capture_interface||'Unavailable');
    setText('adapter', s.network_type==='virtual'?'Not needed':s.adapter_connected ? 'Detected' : 'Missing');
    setText('adapter-note', s.network_type==='virtual'?'Home mode':s.adapter_connected ? 'CANable V2' : 'USB adapter not detected');
    setText('interface', s.capture_interface_exists ? (s.capture_interface_up ? 'UP' : (s.capture_interface_state || 'Unknown').toUpperCase()) : 'Missing');
    setText('interface-note', s.network_type==='virtual'?'Virtual network':s.capture_interface_up?'Interface up':'Interface unavailable');
    setText('frames', s.database_frames.toLocaleString());
    setText('captures', s.database_captures.toLocaleString());
    setText('messages', s.database_messages.toLocaleString());
    setText('receiver-status',s.receiver_running?'Running':'Waiting');
    setText('recording-state',s.recording_active?'Discovery recording active':'Recording paused · live listening');
    const statusDot=$('system-status-dot');
    if(statusDot)statusDot.className='dot '+(s.receiver_running?'good':'warn');
    setText('usb-detail', s.adapter_connected ? 'Detected · 1d50:606f' : 'Not detected');
    setText('can-detail', s.capture_interface_exists ? s.capture_interface_state : 'Not present');
    setText('clock',new Date(s.server_time).toLocaleTimeString());
    setText('updated', 'Updated ' + new Date(s.server_time).toLocaleTimeString());
    setText('refresh-state', s.network_type==='virtual'?'Virtual CAN':s.receiver_running?'Receiver on':'Waiting');
    $('overview-mode-dot').className='dot '+(s.receiver_running?'good':'warn');
  } catch (error) {
    setText('refresh-state', 'Connection lost');
    setText('live-odometer', '—');
    setText('live-odometer-note', 'Connection lost');
    setText('odometer-header', 'Offline');
    resetTraffic();
    $('overview-mode-dot').className='dot bad';
    setText('clock', 'Offline');
    const statusDot=$('system-status-dot');
    if(statusDot)statusDot.className='dot bad';
  } finally { overviewRefreshBusy=false; }
}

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
  const makeSection=(title,items,isField)=>{
    const section=document.createElement('section');section.className='discovery-section';
    const heading=document.createElement('h3');heading.className='discovery-section-title';
    heading.textContent=title+' · '+items.length;section.appendChild(heading);
    let shown=0;
    for(const item of items){
      const field=isField?(item.bit_length===1?'Bit '+item.start_bit:'Bits '+item.start_bit+'–'+(item.start_bit+item.bit_length-1)):'CAN message';
      const canID='0x'+Number(item.can_id).toString(16).toUpperCase();
      const valueLabels=isField?Object.entries(item.value_map||{}).map(([value,label])=>value+' '+label).join(' '):'';
      const searchable=[item.name,item.category,item.description,valueLabels,canID,field,item.extended?'extended':'standard',item.network_id].join(' ').toLowerCase();
      if(manualDiscoveryFilter&&!searchable.includes(manualDiscoveryFilter))continue;
      shown++;
      const row=document.createElement('div');row.className='discovery-row';
      const detail=document.createElement('div');detail.className='discovery-row-detail';
      const name=document.createElement('strong');name.textContent=item.name+' · '+item.category;
      const meta=document.createElement('div');meta.className='discovery-row-meta';
      meta.textContent=canID+' · '+field+' · '+(item.extended?'extended':'standard')+' · network '+item.network_id+' · session #'+item.source_session_id;
      detail.append(name,meta);
      if(isField){
        const definition=document.createElement('div');definition.className='discovery-row-description';
        const labels=Object.entries(item.value_map||{}).map(([value,label])=>value+' = '+label).join(' · ');
        definition.textContent=(item.signal_type||'unsigned')+' · '+(item.signed?'signed':'unsigned')+
          ' · ×'+item.scale+' '+(item.offset?'offset '+item.offset+' ':'')+(item.unit||'')+
          ' · '+(item.status||'provisional')+' · confidence '+Math.round(Number(item.confidence||0)*100)+'%'+
          (labels?' · '+labels:'');
        detail.appendChild(definition);
      }
      if(item.description){const description=document.createElement('div');description.className='discovery-row-description';description.textContent=item.description;detail.appendChild(description);}
      const remove=document.createElement('button');remove.type='button';remove.className='signal-activity-filter-button';remove.textContent='Remove';remove.setAttribute('aria-label','Remove '+item.name);
      remove.addEventListener('click',async()=>{
        remove.disabled=true;
        try{
          await manualJSON(isField?'/api/discoveries/manual-fields':'/api/discoveries/manual-messages',{
            method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:item.id})
          });
          await refreshManualDiscoveries();
          if(manualActivityPayload)renderManualActivity();
        }catch(error){setText('manual-discovery-count','Could not remove: '+error.message);remove.disabled=false;}
      });
      row.append(detail,remove);section.appendChild(row);
    }
    if(!shown){
      const empty=document.createElement('p');empty.className='metric-note';
      empty.textContent=manualDiscoveryFilter?'No matching '+title.toLowerCase()+'.':'None registered yet.';
      section.appendChild(empty);
    }
    list.appendChild(section);
  };
  if(totalManualDiscoveries){
    if(manualDiscoveries.length)makeSection('Messages',manualDiscoveries,false);
    if(manualFieldDiscoveries.length)makeSection('Fields',manualFieldDiscoveries,true);
  } else {
    const empty=document.createElement('div');empty.className='placeholder';
    const strong=document.createElement('strong');strong.textContent='No discoveries yet';
    const note=document.createElement('span');note.textContent='Identify and name a signal to see it here.';
    empty.append(strong,note);list.appendChild(empty);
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
  const canAnnotate=['completed','interrupted'].includes(manualSelectedSessionStatus);
  const existing=manualFieldDiscoveries.find(item=>manualFieldIdentity(item,item.start_bit,item.bit_length)===
    manualFieldIdentity(message,startBit,item.bit_length));
  const wrap=document.createElement('div');wrap.style.cssText='margin-top:7px';
  const open=document.createElement('button');open.type='button';open.className='signal-activity-filter-button';
  open.textContent=existing?'Edit signal definition':'Define this '+(bitLength===8?'byte':'bit');
  open.disabled=!canAnnotate;
  open.setAttribute('aria-expanded','false');
  const editor=document.createElement('div');editor.hidden=true;
  editor.style.cssText='display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:7px;padding:10px 0';
  const field=(labelText,element,wide=false)=>{
    const label=document.createElement('label');label.textContent=labelText;
    label.style.cssText='display:flex;flex-direction:column;gap:3px;min-width:0;font-size:11px;color:var(--muted)'+(wide?';grid-column:1/-1':'');
    element.style.cssText='width:100%;min-width:0;padding:7px;border:1px solid var(--line);border-radius:7px;background:var(--panel2);color:var(--text);font:inherit';
    label.appendChild(element);editor.appendChild(label);return element;
  };
  const name=field('Signal name',Object.assign(document.createElement('input'),{type:'text',maxLength:120,placeholder:'e.g. Brake pedal'}),true);
  name.value=existing?.name||'';
  const category=field('Category',Object.assign(document.createElement('input'),{type:'text',maxLength:80,placeholder:'Body, engine, lighting…'}));
  category.value=existing?.category||'';
  const length=field('Signal length (bits)',document.createElement('select'));
  for(let n=1;n<=64-startBit;n++){const option=document.createElement('option');option.value=String(n);option.textContent=String(n);length.appendChild(option);}
  length.value=String(existing?.bit_length||bitLength);
  const type=field('Signal type',document.createElement('select'));
  for(const [value,label] of [['boolean','Boolean'],['unsigned','Unsigned integer'],['signed','Signed integer'],['enum','Enumerated values']]){
    const option=document.createElement('option');option.value=value;option.textContent=label;type.appendChild(option);
  }
  type.value=existing?.signal_type|| (bitLength===1?'boolean':'unsigned');
  const scale=field('Scale',Object.assign(document.createElement('input'),{type:'number',step:'any',value:String(existing?.scale??1)}));
  const offset=field('Offset',Object.assign(document.createElement('input'),{type:'number',step:'any',value:String(existing?.offset??0)}));
  const unit=field('Unit',Object.assign(document.createElement('input'),{type:'text',maxLength:32,placeholder:'e.g. % or km/h'}));
  unit.value=existing?.unit||'';
  const minimum=field('Minimum',Object.assign(document.createElement('input'),{type:'number',step:'any',placeholder:'Optional'}));
  minimum.value=existing?.minimum??'';
  const maximum=field('Maximum',Object.assign(document.createElement('input'),{type:'number',step:'any',placeholder:'Optional'}));
  maximum.value=existing?.maximum??'';
  const confidence=field('Confidence (0–1)',Object.assign(document.createElement('input'),{type:'number',min:'0',max:'1',step:'0.05',value:String(existing?.confidence??0)}));
  const status=field('Definition status',document.createElement('select'));
  for(const value of ['provisional','confirmed']){const option=document.createElement('option');option.value=value;option.textContent=value==='confirmed'?'Confirmed':'Provisional';status.appendChild(option);}
  status.value=existing?.status||'provisional';
  const valueMap=field('Value labels (one per line: raw value = meaning)',Object.assign(document.createElement('textarea'),{rows:3,placeholder:'0 = Released\n1 = Pressed'}),true);
  valueMap.value=Object.entries(existing?.value_map||{}).map(([value,label])=>value+' = '+label).join('\n')||
    (type.value==='boolean'?'0 = Inactive\n1 = Active':'');
  const description=field('Notes',Object.assign(document.createElement('textarea'),{rows:2,maxLength:500,placeholder:'Optional notes'}),true);
  description.value=existing?.description||'';
  const save=document.createElement('button');save.type='button';save.className='signal-activity-filter-button';
  save.textContent=existing?'Save signal changes':'Register signal';save.disabled=!canAnnotate;save.style.gridColumn='1/-1';
  save.addEventListener('click',async()=>{
    const labels={};
    for(const line of valueMap.value.split('\n')){
      if(!line.trim())continue;
      const parts=line.split('=');
      if(parts.length<2||!parts[0].trim()||!parts.slice(1).join('=').trim()){
        setText('manual-session-status','Value labels must use the format 0 = Released.');return;
      }
      labels[parts[0].trim()]=parts.slice(1).join('=').trim();
    }
    save.disabled=true;
    try{
      await manualJSON('/api/discoveries/manual-fields',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({session_id:manualSelectedSessionID,network_id:message.network_id,can_id:message.can_id,
          extended:message.extended,start_bit:startBit,bit_length:Number(length.value),byte_order:'little_endian',
          name:name.value,category:category.value,description:description.value,signal_type:type.value,
          signed:type.value==='signed',value_map:labels,scale:Number(scale.value),offset:Number(offset.value),
          unit:unit.value,minimum:minimum.value===''?null:Number(minimum.value),
          maximum:maximum.value===''?null:Number(maximum.value),confidence:Number(confidence.value),status:status.value})});
      await refreshManualDiscoveries();renderManualActivity();
      setText('manual-session-status','Saved signal definition: '+name.value.trim()+'. It will be available in future sessions.');
    }catch(error){setText('manual-session-status','Could not save signal: '+error.message);save.disabled=false;}
  });
  open.addEventListener('click',()=>{editor.hidden=!editor.hidden;open.setAttribute('aria-expanded',editor.hidden?'false':'true');});
  editor.appendChild(save);wrap.append(open,editor);container.appendChild(wrap);
}
function manualSignalRawValue(definition,message) {
  let raw=0n;
  for(let bit=0;bit<definition.bit_length;bit++){
    const absolute=definition.start_bit+bit;
    const byte=(message.bytes||message.visibleBytes||[]).find(item=>Math.floor(absolute/8)===item.index);
    const sample=byte?.bits?.find(item=>Number(item.start_bit)===absolute);
    if(!sample)return null;
    if(Number(sample.last_value))raw|=(1n<<BigInt(bit));
  }
  return raw;
}
function manualSignalDisplay(definition,message) {
  const raw=manualSignalRawValue(definition,message);if(raw===null)return 'Waiting for complete signal sample';
  let numeric=Number(raw);
  if(definition.signed&&definition.bit_length<64){
    const sign=1n<<BigInt(definition.bit_length-1);
    if((raw&sign)!==0n)numeric=Number(raw-(1n<<BigInt(definition.bit_length)));
  }else if(definition.signed&&definition.bit_length===64){numeric=Number(BigInt.asIntN(64,raw));}
  const label=definition.value_map?.[String(numeric)];
  if(label!==undefined)return String(numeric)+' · '+label;
  const physical=numeric*Number(definition.scale??1)+Number(definition.offset??0);
  return String(physical)+(definition.unit?' '+definition.unit:'');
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
function renderManualNoiseList() {
  const list=$('manual-noise-list');
  if(!list)return;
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
async function refreshManualNoise() {
  const data=await manualJSON('/api/activity-sessions/background-noise');
  manualNoiseRecords=data.background_noise||[];
  renderManualNoiseList();
}
function updateManualSessionControls() {
  const active=Object.values(manualGridStates).filter(state=>state.status==="active"&&state.sessionID);
  $("manual-session-end").disabled=active.length===0;
  $("manual-session-start").disabled=active.length>0;
  $("manual-session-start").title=active.length?"Monitoring is already active on one or more networks":"Start monitoring on every available CAN network";
  $("manual-session-end").title=active.length?"End all active CAN activity sessions":"No active activity sessions";
  setText("manual-network-status",active.length
    ?active.map(state=>(state===manualGridStates.can0?"HS-CAN":state===manualGridStates.can1?"MS-CAN":"Virtual CAN")+" active").join(" · ")
    :"No activity sessions active");
}
async function refreshManualSessions(preferredSessionID=0) {
  const data=await manualJSON('/api/activity-sessions');
  const sessions=data.sessions||[];
  const preferred=Number(preferredSessionID)||0;
  for(const network of ["can0","can1","vcan0"]) {
    const state=manualGridStates[network];
    const networkSessions=sessions.filter(item=>item.interface===network);
    const active=networkSessions.find(item=>item.status==="active")||null;
    const current=active||(preferred?networkSessions.find(item=>Number(item.id)===preferred):null)||networkSessions[0]||null;
    if(current) {
      const same=state.sessionID===Number(current.id);
      if(!same||state.status!==current.status)startManualGrid(current,network);
      else if(state.status==="active"&&!state.timer)state.timer=setInterval(()=>pollManualGrid(network),250);
      state.status=current.status;
    } else {
      if(state.timer){clearInterval(state.timer);state.timer=null;}
      state.sessionID=0;state.status="";state.cursor=0;state.messages=new Map();
      renderManualGrid(new Set(),network);
      setText("manual-grid-status-"+network,"No activity session · recording paused");
    }
  }
  const selected=manualGridStates[manualGridInspectorNetwork];
  if(selected&&selected.sessionID){
    manualSelectedSessionID=selected.sessionID;manualSelectedSessionStatus=selected.status;
    manualGridMessages=selected.messages;manualGridCursor=selected.cursor;
  } else {
    const fallback=manualGridStates.can0.sessionID?manualGridStates.can0:manualGridStates.can1.sessionID?manualGridStates.can1:manualGridStates.vcan0;
    manualGridInspectorNetwork=fallback===manualGridStates.can1?"can1":fallback===manualGridStates.vcan0?"vcan0":"can0";
    manualSelectedSessionID=fallback.sessionID;manualSelectedSessionStatus=fallback.status;manualGridMessages=fallback.messages;
  }
  const activeCount=Object.values(manualGridStates).filter(state=>state.status==="active"&&state.sessionID).length;
  manualActiveSessionID=manualSelectedSessionID;
  manualSelectedSessionStartFrameID=selected?.cursor||1;
  manualCurrentSessionMode="grid";
  renderActivityMode();updateManualSessionControls();
  setText("manual-session-status",activeCount
    ?activeCount+" independent CAN activity session(s) recording. Both physical networks are monitored concurrently when available."
    :"No active activity sessions. Raw recording paused; live receivers remain running.");
}

function renderManualActivity() {
  const root=$('manual-activity-list');
  if(!root)return;
  root.replaceChildren();
  const payload=manualActivityPayload;
  const canAnnotate=!!payload&&(payload.session.status==='completed'||payload.session.status==='interrupted');
  if(!payload){
    root.textContent='Select a session and refresh its activity.';
    setText('manual-session-summary','Choose a session to inspect raw CAN activity.');
    return;
  }
  if(!canAnnotate)setText('manual-session-summary','Session is still recording. End this session before registering background noise or discoveries.');
  const activeNoise=new Set(manualNoiseRecords.map(manualNoiseIdentity));
  const messages=(payload.messages||[]).map(message=>{
    const visibleBytes=(message.bytes||[]).filter(byte=>{
      const byteKey=[message.network_id,message.can_id,message.extended?1:0,byte.start_bit,8,'little_endian'].join(':');
      if(activeNoise.has(byteKey))return false;
      return (byte.bits||[]).some(bit=>!activeNoise.has([message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':')));
    });
    return {...message,visibleBytes};
  }).filter(message=>message.visibleBytes.length>0);
  let changedBits=0;
  for(const message of messages){
    for(const byte of message.visibleBytes){
      for(const bit of byte.bits||[]){
        const bitKey=[message.network_id,message.can_id,message.extended?1:0,bit.start_bit,1,'little_endian'].join(':');
        if((bit.transitions>0||(payload.baseline_applied&&bit.baseline_changed))&&!activeNoise.has(bitKey))changedBits++;
      }
    }
  }
  setText('manual-session-summary',(payload.frame_count||0).toLocaleString()+' frames · '+
    messages.length.toLocaleString()+' CAN messages · '+changedBits.toLocaleString()+
    ' unexcluded changed bits · '+(payload.measurement_only?'raw measurements only':''));
  const keyFor=message=>manualMessageIdentity(message);
  if(manualSelectedMessageKey&&!messages.some(message=>keyFor(message)===manualSelectedMessageKey))manualSelectedMessageKey='';
  const filtered=messages.filter(message=>{
    if(!manualMessageFilter)return true;
    return [message.can_id_hex,'0x'+Number(message.can_id).toString(16).toUpperCase(),
      message.extended?'extended':'standard',message.frames,message.network_id].join(' ').toLowerCase().includes(manualMessageFilter);
  });
  if(manualSelectedMessageKey&&!filtered.some(message=>keyFor(message)===manualSelectedMessageKey))manualSelectedMessageKey='';
  const workspace=document.createElement('div');workspace.className='activity-workspace';
  workspace.dataset.mobileState='list';
  const browser=document.createElement('section');browser.className='message-browser';
  browser.setAttribute('aria-label','CAN message browser');
  const browserHead=document.createElement('div');browserHead.className='message-browser-head';
  const browserTitle=document.createElement('strong');browserTitle.textContent='CAN messages';
  const browserCount=document.createElement('span');browserCount.className='metric-note';browserCount.textContent=filtered.length+' of '+messages.length;
  const bulkButton=document.createElement('button');bulkButton.type='button';bulkButton.className='signal-activity-filter-button';
  bulkButton.textContent='Exclude baseline';
  bulkButton.disabled=!manualSelectedSessionID||manualSelectedSessionStatus!=='active';
  bulkButton.title='Snapshot the activity so far as a baseline. Hide unchanged background traffic and show subsequent changes.';
  bulkButton.addEventListener('click',()=>resetManualActivityWindow(bulkButton));
  browserHead.append(browserTitle,browserCount,bulkButton);
  const browserList=document.createElement('div');browserList.className='message-browser-list';
  if(!filtered.length){
    if(!messages.length){
      const empty=document.createElement('div');empty.className='placeholder';
      const strong=document.createElement('strong');strong.textContent=payload.baseline_applied?'Baseline excluded · waiting for control activity':'No visible CAN activity';
      const note=document.createElement('span');note.textContent=payload.baseline_applied?'Unchanged background messages are hidden. Operate a switch or pedal to reveal related CAN activity.':'Start observing live CAN messages, then exclude the baseline before testing controls.';
      empty.append(strong,note);browserList.appendChild(empty);
    }else{
      const empty=document.createElement('p');empty.className='metric-note';empty.textContent='No messages match this search.';
      browserList.appendChild(empty);
    }
  }
  for(const message of filtered){
    const key=keyFor(message);
    const item=document.createElement('button');item.type='button';item.className='message-list-item';
    item.setAttribute('aria-pressed',key===manualSelectedMessageKey?'true':'false');
    const previousSeen=manualMessageLastSeen.get(key)||'';
    item.classList.toggle('is-live-active',!!message.last_seen&&message.last_seen!==previousSeen);
    manualMessageLastSeen.set(key,message.last_seen||previousSeen);
    const top=document.createElement('span');top.className='message-list-top';
    const id=document.createElement('span');id.className='message-list-id mono';id.textContent=message.can_id_hex;
    const count=document.createElement('span');count.className='metric-note';count.textContent=message.frames.toLocaleString()+' frames';
    top.append(id,count);
    const meta=document.createElement('span');meta.className='message-list-meta';
    meta.textContent=(message.extended?'Extended':'Standard')+' · '+message.visibleBytes.length+' visible bytes';
    item.append(top,meta);
    item.addEventListener('click',()=>{manualSelectedMessageKey=key;renderManualActivity();});
    browserList.appendChild(item);
  }
  browser.append(browserHead,browserList);
  const inspector=document.createElement('section');inspector.className='message-inspector';
  inspector.setAttribute('aria-label','Selected CAN message inspector');
  const selected=messages.find(message=>keyFor(message)===manualSelectedMessageKey);
  if(!selected){
    const empty=document.createElement('div');empty.className='placeholder';
    const strong=document.createElement('strong');strong.textContent='Select a CAN message';
    const note=document.createElement('span');note.textContent='Choose a message from the list to inspect its byte and bit activity.';
    empty.append(strong,note);inspector.appendChild(empty);
  }else{
    const head=document.createElement('div');head.className='message-inspector-head';
    const title=document.createElement('div');title.className='message-inspector-title';
    const canID=document.createElement('div');canID.className='can-id';canID.textContent=selected.can_id_hex;
    const meta=document.createElement('div');meta.className='metric-note';
    meta.textContent=(selected.extended?'Extended':'Standard')+' frame · network '+selected.network_id+' · '+selected.frames.toLocaleString()+' frames';
    title.append(canID,meta);
    const back=document.createElement('button');back.type='button';back.className='signal-activity-filter-button inspector-close';back.textContent='× Close';
    back.setAttribute('aria-label','Close CAN message details');
    back.addEventListener('click',()=>{manualSelectedMessageKey='';renderManualActivity();});
    head.append(title,back);inspector.appendChild(head);
    const body=document.createElement('div');body.className='message-inspector-body';
    const signalDefinitions=manualFieldDiscoveries.filter(definition=>
      Number(definition.network_id)===Number(selected.network_id)&&Number(definition.can_id)===Number(selected.can_id)&&
      !!definition.extended===!!selected.extended);
    if(signalDefinitions.length){
      const known=document.createElement('section');known.className='byte-card';
      const knownTitle=document.createElement('strong');knownTitle.textContent='Registered signal definitions';known.appendChild(knownTitle);
      for(const definition of signalDefinitions){
        const row=document.createElement('div');row.className='status-row';
        const label=document.createElement('span');label.textContent=definition.name+' · bits '+definition.start_bit+'–'+(definition.start_bit+definition.bit_length-1);
        const value=document.createElement('strong');value.textContent=manualSignalDisplay(definition,selected);
        row.append(label,value);known.appendChild(row);
      }
      body.appendChild(known);
    }
    const existing=manualDiscoveries.find(item=>manualMessageIdentity(item)===manualMessageIdentity(selected));
    const editor=document.createElement('div');editor.className='message-editor';
    const editorHeading=document.createElement('strong');editorHeading.textContent='Message discovery';
    const editorFields=document.createElement('div');editorFields.className='message-editor-fields';
    const nameInput=document.createElement('input');nameInput.type='text';nameInput.maxLength=120;nameInput.placeholder='Message name';nameInput.value=existing?.name||'';nameInput.setAttribute('aria-label','Message name');
    const nameLabel=document.createElement('label');nameLabel.textContent='Name';nameLabel.appendChild(nameInput);
    const categoryInput=document.createElement('input');categoryInput.type='text';categoryInput.maxLength=80;categoryInput.placeholder='e.g. Body, Engine, Lighting';categoryInput.value=existing?.category||'';categoryInput.setAttribute('aria-label','Message category');
    const categoryLabel=document.createElement('label');categoryLabel.textContent='Category';categoryLabel.appendChild(categoryInput);
    const descriptionInput=document.createElement('textarea');descriptionInput.maxLength=500;descriptionInput.rows=2;descriptionInput.placeholder='Optional notes about this message';descriptionInput.value=existing?.description||'';descriptionInput.setAttribute('aria-label','Message notes');
    const descriptionLabel=document.createElement('label');descriptionLabel.textContent='Notes';descriptionLabel.appendChild(descriptionInput);
    const save=document.createElement('button');save.type='button';save.className='signal-activity-filter-button';save.textContent=existing?'Update message discovery':'Save message discovery';save.disabled=!canAnnotate;
    save.addEventListener('click',async()=>{
      save.disabled=true;
      try{
        await manualJSON('/api/discoveries/manual-messages',{method:'POST',headers:{'Content-Type':'application/json'},
          body:JSON.stringify({session_id:manualSelectedSessionID,network_id:selected.network_id,can_id:selected.can_id,
            extended:selected.extended,name:nameInput.value,category:categoryInput.value,description:descriptionInput.value})});
        await refreshManualDiscoveries();
        setText('manual-session-status','Saved '+nameInput.value.trim()+' in '+categoryInput.value.trim()+'.');
        save.textContent='Update message discovery';
      }catch(error){setText('manual-session-status','Could not save discovery: '+error.message);save.disabled=false;}
    });
    editorFields.append(nameLabel,categoryLabel,descriptionLabel);
    editor.append(editorHeading,editorFields,save);body.appendChild(editor);
    for(const byte of selected.visibleBytes){
      const byteKey=[selected.network_id,selected.can_id,selected.extended?1:0,byte.start_bit,8,'little_endian'].join(':');
      const visibleBits=(byte.bits||[]).filter(bit=>!activeNoise.has([selected.network_id,selected.can_id,selected.extended?1:0,bit.start_bit,1,'little_endian'].join(':')));
      const excludedBits=(byte.bits||[]).length-visibleBits.length;
      const card=document.createElement('section');card.className='byte-card';
      const byteHead=document.createElement('div');byteHead.className='byte-head';
      const stats=document.createElement('div');
      const byteTitle=document.createElement('strong');
      byteTitle.textContent='Byte '+byte.index;
      const byteStats=document.createElement('div');byteStats.className='byte-stats';
      byteStats.textContent=byte.samples+' samples · '+byte.changes+' changes · '+byte.unique_values+' distinct values'+(payload.baseline_applied&&byte.baseline_changed?' · differs from baseline':'')+(excludedBits?' · '+excludedBits+' excluded bits':'');
      stats.append(byteTitle,byteStats);
      byteHead.appendChild(stats);
      if(!excludedBits&&(byte.changes>0||(payload.baseline_applied&&byte.baseline_changed))){
        const byteActions=document.createElement('div');byteActions.className='inspector-actions';
        addFieldDiscoveryEditor(byteActions,selected,byte.start_bit,8);
        const markByte=document.createElement('button');markByte.type='button';markByte.className='signal-activity-filter-button';
        markByte.textContent='Mark byte as background';markByte.disabled=!canAnnotate||activeNoise.has(byteKey);
        markByte.addEventListener('click',()=>markManualNoise(selected,byte.start_bit,8,markByte));
        byteActions.appendChild(markByte);byteHead.appendChild(byteActions);
      }
      card.appendChild(byteHead);
      const bitGrid=document.createElement('div');bitGrid.className='bit-grid';
      for(const bit of visibleBits){
        const bitKey=[selected.network_id,selected.can_id,selected.extended?1:0,bit.start_bit,1,'little_endian'].join(':');
        const previousBitState=manualBitLastStates.get(bitKey);
        const currentBitValue=Number(bit.last_value);
        const currentBitTransitions=Number(bit.transitions)||0;
        const bitChanged=previousBitState!==undefined&&
          (previousBitState.value!==currentBitValue||previousBitState.transitions!==currentBitTransitions);
        manualBitLastStates.set(bitKey,{value:currentBitValue,transitions:currentBitTransitions});
        const cell=document.createElement('div');cell.className='bit-cell '+(bit.transitions>0||(payload.baseline_applied&&bit.baseline_changed)?'is-active':'is-quiet');
        if(bitChanged)cell.classList.add('is-bit-flashing');
        const bitLabel=document.createElement('strong');bitLabel.textContent='Bit '+bit.start_bit;
        const bitValue=document.createElement('span');bitValue.className='bit-value';bitValue.textContent=String(currentBitValue);
        const bitStats=document.createElement('div');bitStats.className='bit-stats';
        bitStats.textContent='0: '+bit.zero_count+' · 1: '+bit.one_count+' · changes: '+bit.transitions;
        cell.append(bitLabel,bitValue,bitStats);
        if(bit.transitions>0||(payload.baseline_applied&&bit.baseline_changed)){
          addFieldDiscoveryEditor(cell,selected,bit.start_bit,1);
          const actions=document.createElement('details');actions.className='bit-actions';
          const actionToggle=document.createElement('summary');actionToggle.textContent='⋯';
          actionToggle.title='Bit actions';actions.appendChild(actionToggle);
          const actionContent=document.createElement('div');actionContent.className='bit-actions-content';
          const markBit=document.createElement('button');markBit.type='button';markBit.className='signal-activity-filter-button';
          markBit.textContent='Mark background';markBit.disabled=!canAnnotate||activeNoise.has(bitKey);
          markBit.addEventListener('click',()=>markManualNoise(selected,bit.start_bit,1,markBit));
          actionContent.appendChild(markBit);actions.appendChild(actionContent);cell.appendChild(actions);
        }else{
          const quiet=document.createElement('div');quiet.className='bit-stats';quiet.textContent='No observed transitions';cell.appendChild(quiet);
        }
        bitGrid.appendChild(cell);
      }
      card.appendChild(bitGrid);body.appendChild(card);
    }
    inspector.appendChild(body);
  }
  workspace.append(browser);
  root.appendChild(workspace);
  if(selected){
    const popover=document.createElement('div');popover.className='message-inspector-popover';
    popover.setAttribute('role','presentation');
    popover.addEventListener('click',event=>{
      if(event.target===popover){manualSelectedMessageKey='';renderManualActivity();}
    });
    inspector.setAttribute('role','dialog');inspector.setAttribute('aria-modal','true');
    inspector.setAttribute('aria-label','Live CAN message byte and bit activity');
    popover.appendChild(inspector);root.appendChild(popover);
  }
}
async function loadManualActivity(force=false) {
  if(manualActivityBusy&&!force)return false;
  const sessionID=manualSelectedSessionID;
  const requestID=++manualActivityRequestID;
  if(!sessionID){
    manualActivityBusy=false;manualActivityPayload=null;manualSelectedSessionStatus='';manualSelectedMessageKey='';
    renderManualActivity();
    setText('manual-session-summary','Choose a session to inspect raw CAN activity.');
    setText('manual-session-status','No session selected.');
    updateManualSessionControls();
    return false;
  }
  manualActivityBusy=true;
  try {
    const [activity,noise,messages,fields]=await Promise.all([
      manualJSON('/api/activity-sessions/activity?session_id='+sessionID),
      manualJSON('/api/activity-sessions/background-noise'),
      manualJSON('/api/discoveries/manual-messages'),
      manualJSON('/api/discoveries/manual-fields')
    ]);
    if(requestID!==manualActivityRequestID||sessionID!==manualSelectedSessionID)return false;
    manualActivityPayload=activity;
    manualNoiseRecords=noise.background_noise||[];
    manualDiscoveries=messages.discoveries||[];
    manualFieldDiscoveries=fields.discoveries||[];
    manualSelectedSessionStatus=activity.session.status;
    renderManualDiscoveries();
    // Do not replace the active DOM inspector on every live poll. Keeping it
    // mounted prevents the selected frame popover from flashing/resetting.
    if(!manualSelectedMessageKey)renderManualActivity();
    renderManualNoiseList();updateManualSessionControls();
    setText('manual-session-status','Showing session #'+sessionID+' · '+activity.session.status);
    return true;
  } catch(error) {
    if(requestID===manualActivityRequestID&&sessionID===manualSelectedSessionID)
      setText('manual-session-status','Could not load raw activity: '+error.message);
    return false;
  } finally {
    if(requestID===manualActivityRequestID)manualActivityBusy=false;
  }
}
async function resetManualActivityWindow(button) {
  if(!manualSelectedSessionID||manualSelectedSessionStatus!=='active'||button.disabled)return;
  if(!window.confirm('Exclude the activity observed so far as the baseline? Unchanged background traffic will be hidden; new messages and changes to previously stable bits will appear. Raw CAN frames, the session, discoveries and persistent exclusions will be retained.'))return;
  button.disabled=true;
  try{
    const result=await manualJSON('/api/activity-sessions/activity/reset',{method:'POST',
      headers:{'Content-Type':'application/json'},body:JSON.stringify({session_id:manualSelectedSessionID})});
    manualSelectedMessageKey='';
    manualMessageLastSeen.clear();
    await loadManualActivity(true);
    setText('manual-session-status','Baseline excluded ('+result.baseline_messages+' messages, '+result.baseline_bits+' bits). Showing new or changed activity. Raw CAN frames and discoveries retained.');
  }catch(error){setText('manual-session-status','Could not exclude baseline: '+error.message);button.disabled=false;}
}
async function markManualNoise(message,startBit,bitLength,button) {
  if(!manualSelectedSessionID || !['completed','interrupted'].includes(manualSelectedSessionStatus) || button.disabled)return;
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
// Preserve the accessible SVG play and stop controls.
$('manual-session-start').addEventListener('click',async()=>{
  const button=$('manual-session-start');if(button.disabled)return;
  button.disabled=true;
  const started=[],already=[],failed=[];
  try{
    const status=await manualJSON('/api/status');
    const networks=status.network_type==='physical'?['can0','can1']:['vcan0'];
    const listed=await manualJSON('/api/activity-sessions');
    for(const network of networks){
      const active=(listed.sessions||[]).find(item=>item.interface===network&&item.status==='active');
      if(active){already.push(network);continue;}
      try{
        const result=await manualJSON('/api/activity-sessions/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({analysis_mode:'grid',interface:network})});
        started.push(network);
        if(result.session)listed.sessions.unshift(result.session);
      }catch(error){failed.push(network+': '+error.message);}
    }
    await refreshManualSessions();
    const labels=network=>network==='can0'?'HS-CAN':network==='can1'?'MS-CAN':'Virtual CAN';
    setText('manual-session-status',
      (started.length?'Started '+started.map(labels).join(' and ')+'. ':'')+
      (already.length?'Already active: '+already.map(labels).join(', ')+'. ':'')+
      (failed.length?'Not started: '+failed.join(' · '):'')||
      'No eligible CAN receivers are currently running.');
  }catch(error){
    setText('manual-session-status','Could not start simultaneous monitoring: '+error.message);
    try{await refreshManualSessions();}catch(refreshError){}
  }finally{updateManualSessionControls();}
});
$('manual-session-end').addEventListener('click',async()=>{
  const button=$('manual-session-end');if(button.disabled)return;
  button.disabled=true;
  const active=Object.entries(manualGridStates).filter(([,state])=>state.sessionID&&state.status==='active');
  const ended=[],failed=[];
  for(const [network,state] of active){
    try{
      await manualJSON('/api/activity-sessions/end',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({session_id:state.sessionID})});
      ended.push(network);
    }catch(error){failed.push(network+': '+error.message);}
  }
  try{await refreshManualSessions();}
  catch(error){failed.push('refresh: '+error.message);}
  const labels=network=>network==='can0'?'HS-CAN':network==='can1'?'MS-CAN':'Virtual CAN';
  setText('manual-session-status',
    (ended.length?'Ended '+ended.map(labels).join(' and ')+'. ':'')+
    (failed.length?'Could not end: '+failed.join(' · '):''));
  updateManualSessionControls();
});
$('manual-session-refresh').addEventListener('click',async()=>{
  await Promise.all(["can0","can1","vcan0"].map(network=>pollManualGrid(network)));
  await refreshManualSessions();
});
$('manual-noise-reset').addEventListener('click',async()=>{
  if(!manualNoiseRecords.length){setText('manual-session-status','There are no background-noise exclusions to reset.');return;}
  if(!window.confirm('Remove all '+manualNoiseRecords.length+' background-noise exclusions? Raw CAN frames, activity sessions and manual discoveries will remain untouched.'))return;
  const button=$('manual-noise-reset');button.disabled=true;
  try{
    const result=await manualJSON('/api/activity-sessions/background-noise',{method:'DELETE',
      headers:{'Content-Type':'application/json'},body:JSON.stringify({all:true})});
    await refreshManualNoise();renderManualActivity();
    setText('manual-session-status','Reset complete. Removed '+result.removed+' background-noise exclusions; historical data retained.');
  }catch(error){setText('manual-session-status','Could not reset exclusions: '+error.message);}
  finally{button.disabled=false;}
});

refresh().then(()=>loadActivityPreferences()).then(()=>refreshManualSessions()).catch(error=>setText('manual-session-status','Could not load sessions: '+error.message));
refreshManualNoise().catch(error=>setText('manual-noise-list','Could not load exclusions: '+error.message));
refreshManualDiscoveries().catch(error=>setText('manual-discovery-count','Unavailable: '+error.message));
setInterval(refresh,3000);
let parkingBusy=false, parkingLast=0;
let calData={samples:[],knots:[],saved_at:''},calBusy=false,calLive=null;
function parkingDistance(v){
 if(!v)return '—';
 const knots=calData.knots;
 if(!knots.length){const cm=Math.round((180-(v-1)*155/30)/5)*5;return v===31?'≤~25 cm':'~'+cm+' cm';}
 if(v<knots[0].raw||v>knots[knots.length-1].raw)return 'Out of range';
 for(let i=0;i<knots.length;i++){
  const b=knots[i];if(v===b.raw)return '~'+Math.round(b.cm)+' cm';
  if(v<b.raw&&i>0){const a=knots[i-1];return '~'+Math.round(a.cm+(b.cm-a.cm)*(v-a.raw)/(b.raw-a.raw))+' cm';}
 }
 return '—';
}
function renderCalLive(v){
 calLive=v;
 setText('cal-live-state',v===null?'Unavailable':v===0?'No detection':'Raw '+v+'/31');
 setText('cal-live-value',parkingDistance(v));
 $('cal-fill').style.width=(v===null?0:v/31*100)+'%';
 $('cal-fill').style.background=v>=25?'#ff795b':v>=15?'#ffc16b':'#63c7e5';
 if(v===null)$('cal-meter').removeAttribute('aria-valuenow');else $('cal-meter').setAttribute('aria-valuenow',v);
 $('cal-snapshot').disabled=calBusy||!(v>0);
}
function renderCalData(){
 const root=$('cal-samples');root.replaceChildren();
 for(const p of calData.samples){
  const row=diagnosticNode('div','cal-sample');
  const info=diagnosticNode('span','','Raw '+p.raw+(p.raw===31?' · saturated?':'')+(p.cm===null?' · pending':''));
  const input=document.createElement('input');input.type='number';input.inputMode='decimal';input.min='0.1';input.max='300';input.step='any';input.placeholder='cm';input.value=p.cm===null?'':p.cm;input.setAttribute('aria-label','Measured centimetres for snapshot '+p.id);
  const save=diagnosticNode('button','','Record');save.type='button';save.onclick=()=>{if(!input.checkValidity()||!input.value){input.reportValidity();return;}calAction({action:'measure',id:p.id,cm:Number(input.value)});};
  const del=diagnosticNode('button','','Remove');del.type='button';del.onclick=()=>calAction({action:'delete',id:p.id});
  row.append(info,input,save,del);root.append(row);
 }
 if(!calData.samples.length)root.textContent='No snapshots yet';
 setText('cal-saved',calData.saved_at?'Saved '+new Date(calData.saved_at).toLocaleString('en-GB')+' · '+calData.knots.length+' measured codes':'No saved calibration');
 const g=$('cal-plot-data');g.replaceChildren();
 const pts=calData.knots;const max=Math.max(180,...pts.map(p=>p.cm),...calData.samples.filter(p=>p.cm!==null).map(p=>p.cm));
 const x=v=>35+(v-1)*275/30,y=v=>150-v/max*135;
 function shape(tag,attrs){const el=document.createElementNS('http://www.w3.org/2000/svg',tag);for(const [k,v] of Object.entries(attrs))el.setAttribute(k,v);g.append(el);}
 if(pts.length)shape('polyline',{points:pts.map(p=>x(p.raw)+','+y(p.cm)).join(' '),fill:'none',stroke:'#63c7e5','stroke-width':2});
 for(const p of calData.samples)if(p.cm!==null)shape('circle',{cx:x(p.raw),cy:y(p.cm),r:3,fill:'#ffc16b'});
 const label=document.createElementNS('http://www.w3.org/2000/svg','text');label.setAttribute('x','3');label.setAttribute('y','25');label.setAttribute('font-size','10');label.setAttribute('fill','currentColor');label.textContent=Math.round(max);g.append(label);
 setText('parking-distance-method',calData.knots.length?'Saved outer-right calibration · other sensors provisional':'Uncalibrated estimate');
 renderCalLive(calLive);
}
async function calAction(body){
 if(calBusy)return;
 calBusy=true;renderCalLive(calLive);
 try{
  const response=await fetch('/api/parking/calibration',{cache:'no-store',...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})});
  const data=await response.json();if(!response.ok)throw Error(data.error||'Request failed');
  calData=data;renderCalData();setText('cal-feedback',body?({snapshot:'Snapshot saved. Enter measured distance.',measure:'Measurement recorded.',delete:'Sample removed. Saved curve unchanged until recalculated.',save:'Calibration permanently saved.'}[body.action]||''):'');
 }catch(e){setText('cal-feedback',e.message+' · reload saved samples if connection was interrupted.');}
 finally{calBusy=false;renderCalLive(calLive);}
}
$('cal-snapshot').onclick=()=>calAction({action:'snapshot'});
$('cal-save').onclick=()=>calAction({action:'save'});
document.querySelector('nav [data-view="parking-calibration"]').addEventListener('click',()=>calAction(null));
calAction(null);
function renderParking(data){
 const reading=data&&data.ready&&data.reading;
 const active=reading&&reading.active;
 renderCalLive(active?reading.raw[3]:null);
 setText('parking-state',!reading?'Data unavailable':active?'Reverse signature · provisional':'Inactive / unverified');
 for(let i=0;i<4;i++){
  const v=active?reading.raw[i]:null;
  // Temporary linear estimate: code 1 = 180 cm, code 31 = 25 cm.
  // Do not present zero as a measured distance or saturation as exact.
  const cm=v>0?Math.round((180-(v-1)*155/30)/5)*5:null;
  setText('park-distance-'+i,parkingDistance(v));
  setText('park-raw-'+i,v===null?'Unavailable':v===0?'No reading':'Raw '+v+'/31');
  const count=v>0?Math.ceil(v/31*5):0;
  const colour=v>=25?'#ff795b':v>=15?'#ffc16b':'#63c7e5';
  for(let k=0;k<5;k++){
   const el=$('park-bar-'+i+'-'+k);
   el.setAttribute('stroke',k<count?colour:'#8692a0');
   el.setAttribute('stroke-opacity',k<count?'1':'.15');
  }
 }
}
async function refreshParking(){
 if(parkingBusy||document.hidden||($('dashboard').hidden&&$('parking-calibration').hidden))return;
 parkingBusy=true;
 const started=performance.now();
 const controller=new AbortController();
 const timeout=setTimeout(()=>controller.abort(),700);
 try{
  const response=await fetch('/api/parking',{cache:'no-store',signal:controller.signal});
  if(!response.ok)throw Error('HTTP '+response.status);
  const data=await response.json();
  if(performance.now()-started>700)throw Error('stale');
  parkingLast=performance.now();renderParking(data);
 }catch(e){parkingLast=0;renderParking(null);}
 finally{clearTimeout(timeout);parkingBusy=false;}
}
setInterval(()=>{if(performance.now()-parkingLast>1000)renderParking(null);refreshParking();},250);
document.addEventListener('visibilitychange',()=>{parkingLast=0;renderParking(null);});
refreshParking();
setInterval(()=>{
  if(manualSelectedSessionID>0&&manualSelectedSessionStatus==='active'&&manualCurrentSessionMode==='control')
    loadManualActivity();
},1500);
</script>
</body>
</html>`
