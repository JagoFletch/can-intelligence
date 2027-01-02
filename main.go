package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net"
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
 battery batteryDiagnosticState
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

 if len(os.Args)==3 && os.Args[1]=="--historical-catalogue" {
 if err:=runHistoricalCatalogue(dbPath,os.Args[2]);err!=nil{log.Fatalf("Historical catalogue: %v",err)}
 return
 }

	if len(os.Args)==2 && os.Args[1]=="--research-daemon" {
 if err:=runResearchDaemon(dbPath);err!=nil{log.Fatalf("Research daemon: %v",err)}
 return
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
	if err := initOTARecordings(db); err != nil { log.Fatalf("Cannot initialise OTA recording continuations: %v",err) }
	if err := recoverInterruptedActivitySessions(db); err != nil {
		log.Fatalf("Cannot recover interrupted activity sessions: %v", err)
	}

	captureManager := NewCaptureManager(db)
	captureManager.sessionOnly = true
	app := &App{db: db, capture: captureManager, odometer: NewOdometerState(), odometerTest: NewOdometerDiscoveryState()}

	receiverContext, receiverCancel := context.WithCancel(context.Background())
 catalogueContext,catalogueCancel:=context.WithCancel(context.Background())
 defer catalogueCancel()
 catalogueDone:=make(chan struct{})
 if os.Getenv("CAN_INTELLIGENCE_DISABLE_CATALOGUE")!="1"{
 captureManager.catalogue=newSignalCatalogue(dbPath+".catalogue.json")
 go func(){defer close(catalogueDone);captureManager.catalogue.run(catalogueContext)}()
 }else{close(catalogueDone)}
 go captureManager.syncResearchRegistry(receiverContext)
	receiverDone := make(chan struct{})
	go func() {
		defer close(receiverDone)
		app.runReceiverSupervisor(receiverContext)
	}()

	fuelDone := make(chan struct{})
	go func(){defer close(fuelDone);app.runFuelCalibration(receiverContext)}()

	mux := http.NewServeMux()
 mux.HandleFunc("/api/research/status",proxyResearchStatus)
 mux.HandleFunc("/api/research/provider",proxyResearchProviderAdmin)
 mux.HandleFunc("/api/research/decision-export",proxyDecisionExport)
 mux.HandleFunc("/api/research/exchange",proxyResearchExchange)
 mux.HandleFunc("/api/research/notifications",proxyResearchNotifications)
 mux.HandleFunc("/api/research/core-health",app.handleResearchCoreHealth)
 mux.HandleFunc("/api/research/catalogue",captureManager.catalogue.handle)
 mux.HandleFunc("/", app.handleHome)
	mux.HandleFunc("/api/health", app.handleHealth)
	mux.HandleFunc("/settings", app.handleNetworkSettings)
	mux.HandleFunc("/api/ota", handleOTA)
 mux.HandleFunc("/api/ota/maintenance",handleOTAMaintenance)
 mux.HandleFunc("/api/ota/prepare-recordings",app.handleOTAPrepareRecordings)
	mux.HandleFunc("/api/network/status", app.handleNetworkStatus)
	mux.HandleFunc("/api/network/manage", app.handleNetworkManagement)
	mux.HandleFunc("/api/diagnostics/report", app.handleDiagnosticReport)
	mux.HandleFunc("/api/status", app.handleStatus)
	mux.HandleFunc("/api/signals/live", app.handleLiveSignals)
 mux.HandleFunc("/api/battery/refresh", app.handleBatteryRefresh)
	mux.HandleFunc("/api/fuel/calibration", app.handleFuelCalibration)
	mux.HandleFunc("/api/interesting-places", app.handleInterestingPlaces)
	mux.HandleFunc("/api/signals/overview", app.handleLiveSignalOverview)
	mux.HandleFunc("/api/parking", app.handleParkingReading)
	mux.HandleFunc("/api/parking/calibration", app.handleParkingCalibration)
	mux.HandleFunc("/api/odometer", app.handleOdometerDiscovery)
	mux.HandleFunc("/api/odometer/report", app.handleOdometerReport)
	mux.HandleFunc("/api/discoveries/diagnostic", app.handleDiagnosticDiscoveries)
	mux.HandleFunc("/api/transmission/safety", app.handleTransmissionSafety)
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

		select {case <-fuelDone: case <-time.After(6*time.Second):log.Printf("Fuel calibration worker did not stop within six seconds")}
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

        catalogueCancel()
        select{case <-catalogueDone:case <-time.After(2*time.Second):log.Printf("Signal catalogue checkpoint did not finish before shutdown")}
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
	if err := initTransmissionSafety(db); err != nil { return err }
	if _,err:=db.Exec("CREATE TABLE IF NOT EXISTS live_signal_overview (signal_id TEXT PRIMARY KEY, position INTEGER NOT NULL)"); err!=nil {return err}
	if _,err:=db.Exec("CREATE TABLE IF NOT EXISTS interesting_places (id INTEGER PRIMARY KEY, saved_at TEXT NOT NULL, latitude REAL NOT NULL, longitude REAL NOT NULL)");err!=nil{return err}
	if err := initParkingCalibration(db); err != nil { return err }
	if err := initFuelCalibration(db); err != nil { return err }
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

	// Selected capture source: explicit virtual mode or physical CAN (default).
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
		status.OdometerStatus = "Waiting for physical CAN"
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
  writeJSON(w, http.StatusOK, map[string]interface{}{"ready":false,"home":err==nil && source.networkType=="virtual"}); return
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
.parking-body svg{display:block;width:100%;height:auto;max-height:590px}
.parking-values{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:6px;text-align:center}
.parking-values strong{display:block;font-size:19px;font-weight:500;font-variant-numeric:tabular-nums}
.parking-values small{font-size:11px;color:var(--muted)}
.parking-panel .parking-note{margin:14px 0 0;font-size:11px;line-height:1.5}
@media(max-width:680px){.parking-panel{padding:16px}.parking-values strong{font-size:16px}}
@media(max-width:680px){nav{grid-template-columns:repeat(5,minmax(0,1fr))}nav button{font-size:10px;padding:6px 2px}}
.calibration-panel{padding:20px;margin:16px 0;border-radius:24px}
.calibration-panel h3{font-weight:500;font-size:16px;margin:0 0 12px}
.cal-parking-graphic{display:block;width:100%;max-width:390px;height:auto;margin:12px auto;overflow:hidden}
.cal-sensor-caption{text-align:center;margin:8px 0 12px}
.cal-large{font-size:42px;letter-spacing:-.04em;margin:16px 0;font-variant-numeric:tabular-nums}
.cal-track{height:18px;background:rgba(255,255,255,.08);border-radius:12px;overflow:hidden}
#cal-fill{height:100%;width:0;background:#63c7e5;border-radius:12px;transition:width .12s}
.cal-scale{display:flex;justify-content:space-between;font-size:11px;color:var(--muted);margin-top:6px}
.cal-sample{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:12px 0;border-top:1px solid var(--line-soft)}
.cal-sample input{width:100px;min-width:0}.cal-sample span{flex:1;min-width:70px}
.calibration-panel button{min-height:44px}.calibration-panel button:disabled{opacity:.45}
#cal-plot{display:block;width:100%;max-width:420px;margin:auto}
#cal-feedback{position:sticky;bottom:85px;background:var(--surface);padding:8px;border-radius:10px}

/* Cockpit design system: solid low-glare surfaces, legible hierarchy and
   predictable controls. Technical inspectors remain parked-use tools. */
:root{color-scheme:dark;--bg:#101214;--surface:#1b1f23;--surface-raised:#292e34;--surface-inset:#111518;--line:#414950;--line-soft:#30363c;--text:#f4f6f8;--muted:#b6c0ca;--accent:#94c8ff;--accent-strong:#72b1f4;--accent-soft:#243c54;--blue:#94c8ff;--orange:#ffc06a;--red:#ff9b9b;--radius:20px;--radius-sm:12px}
html,body{background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;font-size:16px;line-height:1.45;letter-spacing:0;scroll-behavior:auto}
body::before,body::after{display:none}
.site-top{background:var(--bg);border:0;backdrop-filter:none;-webkit-backdrop-filter:none}
header{max-width:1280px;min-height:64px;padding:10px 24px;gap:10px}
h1{font-size:18px;font-weight:650;letter-spacing:-.025em}.subtitle{display:none}
.logo,.logo svg{color:var(--accent);width:30px;height:30px}
.logo{display:grid;place-items:center;background:transparent;flex:0 0 30px}
header a,.icon-button{min-width:56px;min-height:56px;display:inline-flex;align-items:center;justify-content:center;border-radius:16px}
h2{font-size:clamp(26px,4vw,36px);line-height:1.15;font-weight:650;letter-spacing:-.035em;margin:0 0 12px}
h3,.panel-head strong{font-size:18px;font-weight:650;letter-spacing:-.015em}
.metric-note,.intro,small,.subtitle{font-size:14px;color:var(--muted);line-height:1.5}
.metric-label{font-size:14px;color:var(--muted);font-weight:550;text-transform:none;letter-spacing:0}
.metric-value,.diagnostic-overview-value,.odo-number{font-variant-numeric:tabular-nums;letter-spacing:-.035em;font-weight:650;color:var(--text)}
.metric-value,.diagnostic-overview-value{font-size:clamp(25px,4vw,38px);line-height:1.15}
.card,.panel,.glass,.message-browser,.message-inspector,.discovery-details,.discovery-group,.dual-can-grid-panel,.diagnostic-group,.traffic-card,.odo-block{background:var(--surface);border:0;border-radius:var(--radius);box-shadow:none;backdrop-filter:none;-webkit-backdrop-filter:none}
.panel-head{padding:18px 20px;border-bottom:1px solid var(--line-soft)}
.panel-body{padding:20px}
button:not(.grid-squircle):not(.bit-grid-cell),.action-button,.signal-activity-filter-button{min-height:52px;border-radius:14px;border:1px solid transparent;background:var(--surface-raised);color:var(--text);font-size:15px;font-weight:600;padding:10px 16px;box-shadow:none;transition:none;touch-action:manipulation}
button:disabled{opacity:.48;cursor:not-allowed}
button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible{outline:3px solid var(--blue);outline-offset:3px}
button:active{transform:none}
button.primary,.action-button.primary{background:var(--accent);color:#101b27;border-color:transparent}
button.danger,.action-button.danger{background:#43282a;color:#ffd5d5}
input:not([type=checkbox]):not([type=range]),select,textarea{min-height:52px;font-size:16px;border:1px solid var(--line);border-radius:12px;background:var(--surface-inset);color:var(--text)}
label{font-size:14px;font-weight:550}
.status-row{min-height:52px;align-items:center;padding:12px 0;gap:16px;border-bottom:1px solid var(--line-soft)}
.status-row span:last-child{font-variant-numeric:tabular-nums}
details>summary{cursor:pointer;min-height:52px;padding:14px 0}
nav{position:sticky;top:64px;z-index:21;display:flex;justify-content:center;gap:6px;width:min(calc(100% - 40px),1100px);max-width:none;margin:0 auto;padding:6px;border:0;border-radius:20px;background:var(--surface);box-shadow:none;backdrop-filter:none}
nav button:not(.grid-squircle){flex:1;min-width:0;min-height:60px;display:flex;align-items:center;justify-content:center;gap:8px;padding:8px 10px;background:transparent;color:var(--muted);font-size:14px;border-radius:14px;white-space:normal}
nav button.active,nav button[aria-current=page]{background:var(--accent-soft);color:var(--accent);box-shadow:none}
nav button svg{width:23px;height:23px;flex:none}
main{width:min(calc(100% - 48px),1160px);padding:24px 0 48px}
#dashboard .overview-top{margin:0 0 18px;flex-wrap:wrap}
.eyebrow{font-size:13px;letter-spacing:.02em;text-transform:none;color:var(--muted)}
.overview-mode{font-size:13px;white-space:normal;flex-wrap:wrap}
.overview-hero{grid-template-columns:1fr;gap:16px;margin:0 0 16px;padding:0}
.odo-block{min-height:132px;padding:24px}
.odo-number{font-size:clamp(38px,7vw,68px);margin:6px 0;white-space:normal}
#live-signal-panel{padding:0!important;margin:0 0 20px!important;background:transparent}
#live-signal-panel .traffic-head{align-items:center;margin-bottom:10px}
#live-signal-widgets{grid-template-columns:repeat(auto-fit,minmax(min(100%,160px),1fr));gap:12px;margin:0}
#live-signal-widgets>.telemetry-tile{background:var(--surface);border-radius:var(--radius);padding:18px;min-width:0;min-height:116px;display:flex;flex-direction:column;justify-content:space-between;gap:6px}
#live-signal-widgets .diagnostic-overview-value{overflow-wrap:anywhere}
#live-signal-options{padding:12px 18px;background:var(--surface);border-radius:var(--radius);margin-top:12px}
#live-signal-options button{min-width:48px}
.overview-status{grid-template-columns:repeat(3,minmax(0,1fr));margin:12px 0;padding:16px 0}
.overview-status .metric-value{font-size:20px}.overview-status .metric-note{display:block;font-size:13px}
.overview-totals{margin:12px 0;gap:12px}.overview-totals .metric-value{font-size:24px}
.overview-detail{border:0;margin:16px 0;padding:0}
.overview-detail>summary{font-size:16px;color:var(--text);font-weight:600}
.traffic-card{min-height:0;padding:20px;margin:12px 0}.traffic-plot{height:86px}
.parking-panel{padding:20px;margin:16px 0}.parking-body svg{max-height:420px}
#signal-activity .activity-mode-button.session-action{min-height:56px;width:56px;min-width:56px;flex-basis:56px}
#signal-activity .activity-mode-switch .activity-mode-button{min-height:52px;min-width:52px}
#signal-activity #manual-grid-workspace>.signal-activity-toolbar>button{min-height:48px;font-size:14px;border-radius:12px}
:is(#research,#app-preferences) button{min-height:48px;font-size:14px}
:is(#research,#app-preferences) .research-card,:is(#research,#app-preferences) .research-page>.panel,:is(#research,#app-preferences) .research-page>details{background:var(--surface)}
#research-ai-indicator{min-height:0!important;min-width:0;width:24px;height:24px;padding:0!important;background:transparent!important}
@media(max-width:680px){
 header{min-height:60px;padding:6px 16px}h1{font-size:17px}
 nav{position:fixed;top:auto;left:8px;right:8px;bottom:0;width:auto;max-width:none;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:3px;padding:6px 6px calc(6px + env(safe-area-inset-bottom));border-radius:20px 20px 0 0}
 nav button:not(.grid-squircle){min-height:53px;font-size:12px;flex-direction:column;gap:3px;padding:5px 3px}nav button svg{width:21px;height:21px}
 main{width:calc(100% - 32px);padding:18px 0 calc(152px + env(safe-area-inset-bottom))}
 #live-signal-widgets{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
 #live-signal-widgets>.telemetry-tile{padding:14px;min-height:112px}
 .overview-status{grid-template-columns:1fr;padding:4px 16px}.overview-status>div{padding:12px 0}.overview-status>div+div{border-left:0;border-top:1px solid var(--line-soft)}
 .overview-totals{grid-template-columns:repeat(2,minmax(0,1fr))}
 .panel-head,.panel-body{padding:16px}
 .odo-block{padding:20px}.metric-label{font-size:14px}
}
@media(orientation:landscape) and (max-height:550px){
 .site-top{position:relative}header{min-height:48px;padding:4px 16px}
 nav{position:sticky;top:0;bottom:auto;left:auto;right:auto;display:flex;width:calc(100% - 24px);margin:0 auto;padding:4px;border-radius:16px}
 nav button:not(.grid-squircle){min-height:56px;flex-direction:row;gap:5px;font-size:13px;padding:6px}
 main{width:calc(100% - 32px);padding:14px 0 24px}
 #live-signal-widgets{grid-template-columns:repeat(auto-fit,minmax(145px,1fr))}
 .overview-status{grid-template-columns:repeat(3,minmax(0,1fr))}
 .overview-status>div{padding:0 12px}.overview-status>div+div{border-top:0;border-left:1px solid var(--line-soft)}
}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important;scroll-behavior:auto!important}}


/* Translucent cockpit: depth without losing readable foreground contrast. */
:root{--bg:#13161c;--text:#f4f5f8;--muted:#bfc5d0;--accent:#a4ccfa;--blue:#a4ccfa;--surface:rgba(35,42,53,.57);--surface-raised:rgba(215,229,255,.095);--surface-inset:rgba(9,13,21,.43);--line:rgba(217,230,255,.17);--line-soft:rgba(217,230,255,.09);--accent-soft:rgba(136,185,244,.19);--radius:24px}
html{background:#13161c}
body{position:relative;isolation:isolate;background:#13161c;font-weight:400}
body::before{display:block;content:"";position:fixed;inset:0;z-index:-1;pointer-events:none;background:radial-gradient(ellipse at 88% 2%,rgba(114,148,189,.32),transparent 46%),radial-gradient(ellipse at 9% 48%,rgba(97,105,146,.24),transparent 53%),radial-gradient(ellipse at 93% 100%,rgba(157,109,85,.20),transparent 48%),linear-gradient(155deg,#242b37,#151923 53%,#14171d)}
body::after{display:none}
.site-top{background:rgba(19,23,32,.52);backdrop-filter:blur(18px);-webkit-backdrop-filter:blur(18px)}
h1{font-weight:550;letter-spacing:-.025em}
h2{font-weight:450;letter-spacing:-.045em}
h3,.panel-head strong{font-weight:550;letter-spacing:-.025em}
.metric-label{font-weight:450}.metric-value,.diagnostic-overview-value,.odo-number{font-weight:500}
button:not(.grid-squircle):not(.bit-grid-cell),.action-button{background:rgba(219,232,255,.075);border:1px solid rgba(220,233,255,.13);font-weight:550;box-shadow:inset 0 1px 0 rgba(255,255,255,.04)}
button.primary,.action-button.primary{background:rgba(138,185,244,.23);color:#e5f1ff;border-color:rgba(162,204,255,.36)}
button:disabled{opacity:.36}
button:focus-visible,a:focus-visible,input:focus-visible,summary:focus-visible{outline:2px solid var(--blue);outline-offset:3px}

.card,.panel,.glass,.message-browser,.message-inspector,.discovery-details,.discovery-group,.dual-can-grid-panel,.diagnostic-group,.traffic-card,.odo-block,#live-signal-widgets>.telemetry-tile{
 background:linear-gradient(145deg,rgba(216,231,255,.105),rgba(140,159,189,.035)),rgba(23,28,38,.35);border:1px solid var(--line);border-top-color:rgba(228,239,255,.25);box-shadow:inset 0 1px 0 rgba(255,255,255,.035),0 8px 28px rgba(0,0,0,.14);backdrop-filter:blur(12px);-webkit-backdrop-filter:blur(12px)}
#live-signal-panel{background:transparent;border:0;box-shadow:none;backdrop-filter:none;-webkit-backdrop-filter:none}
nav{background:rgba(35,42,54,.70);border:1px solid var(--line);box-shadow:0 8px 28px rgba(0,0,0,.2),inset 0 1px 0 rgba(255,255,255,.075);backdrop-filter:blur(18px);-webkit-backdrop-filter:blur(18px);border-radius:24px}
nav button:not(.grid-squircle){border:0;background:transparent}
nav button.active,nav button[aria-current=page]{background:var(--accent-soft);color:#e3efff;box-shadow:inset 0 1px 0 rgba(224,238,255,.16)}
.odo-block{background:radial-gradient(ellipse at 95% 100%,rgba(143,185,240,.16),transparent 65%),linear-gradient(145deg,rgba(216,231,255,.12),rgba(140,159,189,.035))}
:is(#research,#app-preferences) .research-card,:is(#research,#app-preferences) .research-page>.panel,:is(#research,#app-preferences) .research-page>details{background:var(--surface)}
@media(max-width:680px){nav{bottom:max(8px,env(safe-area-inset-bottom));border-radius:24px;padding:6px}main{padding-bottom:calc(160px + env(safe-area-inset-bottom))}}
@media(orientation:landscape) and (max-height:550px){nav{bottom:auto;border-radius:18px}main{padding-bottom:24px}}
@supports not ((backdrop-filter:blur(1px)) or (-webkit-backdrop-filter:blur(1px))){nav,.site-top{background:#252d39}}


/* Precision pass: equal-cell floating dock, compact controls, lighter lists. */
input[type="checkbox"]{appearance:auto;-webkit-appearance:checkbox;width:18px;height:18px;min-width:18px;min-height:18px;max-width:18px;max-height:18px;padding:0;margin:0;vertical-align:middle;accent-color:var(--blue);flex:none}
nav[aria-label="Primary navigation"]{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));grid-auto-rows:56px;align-items:stretch;gap:4px;padding:5px;width:min(calc(100% - 48px),960px);background:rgba(18,23,33,.90);border:1px solid rgba(204,222,250,.29);box-shadow:0 10px 32px rgba(0,0,0,.5),0 0 0 4px rgba(8,12,19,.12),inset 0 1px 0 rgba(255,255,255,.11);backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px)}
nav[aria-label="Primary navigation"]>button{display:flex;flex-direction:row;align-items:center;justify-content:center;gap:6px;width:100%;height:100%;min-height:0;min-width:0;margin:0;padding:5px 6px;border:0;border-radius:15px;background:transparent;box-shadow:none;font-size:12px;line-height:1.15;font-weight:500;color:var(--muted)}
nav[aria-label="Primary navigation"]>button svg{width:21px;height:21px;flex:0 0 21px}
nav[aria-label="Primary navigation"]>button span{min-width:0;text-align:center}
nav[aria-label="Primary navigation"]>button.active,nav[aria-label="Primary navigation"]>button[aria-current="page"]{color:#eef5ff;background:rgba(164,204,250,.17);box-shadow:inset 0 1px 0 rgba(222,239,255,.15)}
#live-signal-discoveries{padding:4px 16px 8px}
#live-signal-discoveries .signal-list-row{display:grid;grid-template-columns:minmax(0,1fr) 66px;align-items:center;gap:10px;padding:12px 0;min-height:0}
.signal-list-info{min-width:0}
.signal-list-title{display:block;font-size:15px;font-weight:600;line-height:1.3;margin-bottom:3px;overflow-wrap:anywhere}
.signal-list-description{font-size:13px;color:var(--muted);line-height:1.4;overflow-wrap:anywhere}
.signal-list-source{font:11px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace;color:var(--muted);margin-top:4px;overflow-wrap:anywhere}
#live-signal-discoveries .overview-choice{display:flex;align-items:center;justify-content:center;gap:6px;min-height:44px;margin:0;padding:0 2px;cursor:pointer;font-size:11px;font-weight:500;color:var(--muted)}
#live-signal-discoveries .overview-choice input{appearance:auto;-webkit-appearance:checkbox;width:18px;height:18px;min-width:18px;min-height:18px;max-width:18px;max-height:18px;margin:0;padding:0;flex:none}
#live-signal-discoveries .overview-choice-text{color:var(--muted);max-width:none;text-align:left;white-space:nowrap}
#live-signal-options .signal-option-choice{display:flex;align-items:center;gap:9px;min-height:44px;margin:0}
#live-signal-options .signal-option-row{padding:5px 0;min-height:48px}
#discoveries .panel-head{padding:13px 16px}
#discoveries #fuel-calibration-panel>summary{min-height:44px;padding:10px 0;font-weight:500}
.panel-head,.panel-body{padding:14px 16px}
.status-row{min-height:44px;padding:8px 0}
details>summary{min-height:44px;padding:10px 0}
.card,.panel,.glass{border-radius:20px}
button:not(.grid-squircle):not(.bit-grid-cell){font-weight:500}
@media(max-width:680px) and (orientation:portrait){
 nav[aria-label="Primary navigation"]{position:fixed;top:auto;left:12px;right:12px;bottom:max(10px,env(safe-area-inset-bottom));width:auto;grid-template-columns:repeat(3,minmax(0,1fr));grid-template-rows:repeat(2,57px);grid-auto-rows:57px;gap:3px;padding:5px;border-radius:24px;z-index:45}
 nav[aria-label="Primary navigation"]>button{flex-direction:column;gap:3px;font-size:11px;padding:4px;white-space:nowrap}
 nav[aria-label="Primary navigation"]>button svg{width:21px;height:21px;flex:0 0 21px}
 main{padding-bottom:calc(174px + env(safe-area-inset-bottom))}
}
@media(orientation:landscape) and (max-height:550px){
 nav[aria-label="Primary navigation"]{position:sticky;top:0;bottom:auto;left:auto;right:auto;width:calc(100% - 24px);grid-template-columns:repeat(6,minmax(0,1fr));grid-auto-rows:50px;gap:3px;padding:4px;border-radius:18px}
 nav[aria-label="Primary navigation"]>button{font-size:11px;gap:4px}
 main{padding-bottom:24px}
}

 
/* Task-oriented navigation and direct function finder */
.task-finder-wrap{max-width:960px;margin:10px auto;padding:0 16px;position:relative}
#task-finder-open{display:flex;align-items:center;gap:9px;width:100%;min-height:44px;border-radius:16px;background:rgba(180,205,240,.08);border:1px solid rgba(180,205,240,.20);font-size:14px;color:var(--muted)}
#task-finder{position:absolute;top:100%;left:16px;right:16px;z-index:55;max-height:65vh;overflow:auto;padding:14px;background:rgba(22,28,40,.96);border:1px solid rgba(180,205,240,.30);border-radius:20px;box-shadow:0 15px 40px rgba(0,0,0,.45);backdrop-filter:blur(22px)}
#task-finder label{font-size:13px;color:var(--muted)}
#task-search{display:block;width:100%;min-height:44px;font-size:16px;margin:8px 0}
#task-results{display:grid;gap:4px}
#task-results .task-result{display:flex;flex-direction:column;align-items:flex-start;text-align:left;gap:3px;width:100%;min-height:48px;padding:9px 12px;border:0;border-radius:12px;background:rgba(180,205,240,.07)}
#task-results .task-result small{font-size:11px;color:var(--muted)}
#research-page-inbox #research-experiments,#research-page-inbox #research-validation{margin-bottom:16px}
#parking-calibration-heading{margin:20px 0 8px}
#parking-calibration #fuel-calibration-panel{padding:14px!important}

nav[aria-label="Primary navigation"]{grid-template-columns:repeat(3,minmax(0,1fr));grid-template-rows:56px;grid-auto-rows:56px}
nav[aria-label="Primary navigation"]>.secondary-destination{display:none!important}
:is(#research,#app-preferences) .research-status-detail{margin:10px 0;border:0;padding:0}
:is(#research,#app-preferences) .research-main-switch{margin:10px 0}
:is(#research,#app-preferences) .research-main-switch .research-switch{padding:4px 12px;border:1px solid rgba(180,205,240,.2);border-radius:14px}
#can-advanced-tools{margin:16px 0;padding:14px}
@media(max-width:680px){nav[aria-label="Primary navigation"]{grid-template-columns:repeat(3,minmax(0,1fr));grid-template-rows:57px;grid-auto-rows:57px}main{padding-bottom:calc(90px + env(safe-area-inset-bottom))!important}}

.compact-tool{margin:10px 0!important;padding:12px 14px!important;border-radius:16px}
.compact-tool>summary,#can-advanced-tools>summary{font-weight:600;min-height:44px;padding:9px 0;cursor:pointer}
.compact-tool[open]>summary{margin-bottom:8px}
#parking-calibration-heading>.calibration-panel{margin:10px 0}
:is(#research,#app-preferences) .workboard{margin:8px 0}
:is(#research,#app-preferences) .research-status-detail{font-size:12px}
:is(#research,#app-preferences) .research-page>details>summary{font-size:14px;min-height:44px}

#research-task-bell{position:relative;flex:none;width:44px;height:44px;min-height:44px;display:grid;place-items:center;padding:0;border:0;background:transparent;box-shadow:none;color:var(--text);border-radius:14px}
#research-task-bell svg{width:23px;height:23px}
#research-task-badge{position:absolute;top:1px;right:0;min-width:20px;height:20px;padding:0 4px;border-radius:20px;background:#efb45f;color:#24170b;border:2px solid #19212d;display:grid;place-items:center;font-size:10px;font-weight:750;font-variant-numeric:tabular-nums;line-height:1}
#research-task-badge[hidden]{display:none!important}
:is(#research,#app-preferences) .workboard{grid-template-columns:1fr}
:is(#research,#app-preferences) .research-inline-switch{margin:0 0 8px!important;min-height:44px;border-bottom:1px solid rgba(180,205,240,.15)}
:is(#research,#app-preferences) .research-choice-heading{margin:12px 0 4px}
:is(#research,#app-preferences) .research-choice-heading h3{margin:0 0 3px}
:is(#research,#app-preferences) .research-task-section{margin:12px 0 18px}
:is(#research,#app-preferences) .research-task-section>h3,#research-page-evidence>h3{margin:16px 0 6px;font-size:15px}
:is(#research,#app-preferences) .research-task-section form{border-left:3px solid rgba(255,195,113,.55)}
:is(#research,#app-preferences) .research-task-section details>summary{font-size:13px}
:is(#research,#app-preferences) .research-results-list{padding:8px 12px}

:is(#research,#app-preferences) .provider-card-header{display:flex;align-items:center;justify-content:space-between;gap:12px}
:is(#research,#app-preferences) .provider-card-header h3{margin:0;font-size:18px;font-weight:650}
:is(#research,#app-preferences) #research-provider-add{display:grid;place-items:center;width:44px;height:44px;padding:0;background:transparent;border:0;box-shadow:none;color:inherit}
:is(#research,#app-preferences) #research-provider-cards{display:grid;gap:10px;margin:12px 0 16px}
:is(#research,#app-preferences) .provider-pool-card{display:flex;align-items:center;text-align:left;width:100%;gap:12px;padding:15px 12px;border:1px solid rgba(160,184,214,.08);border-radius:14px;background:rgba(51,68,92,.48);box-shadow:none;min-height:68px;color:inherit}
:is(#research,#app-preferences) .provider-mark{display:grid;place-items:center;width:26px;height:26px;border-radius:7px;background:rgba(255,255,255,.10);font-size:20px;font-weight:750;flex:none}
:is(#research,#app-preferences) .provider-mark[data-provider=groq]{color:#ff9c80}
:is(#research,#app-preferences) .provider-mark[data-provider=google]{color:#9bbdff}
:is(#research,#app-preferences) .provider-card-copy{min-width:0;flex:1;display:grid;gap:4px}
:is(#research,#app-preferences) .provider-card-copy strong{font-size:14px;font-weight:650}
:is(#research,#app-preferences) .provider-card-copy small{font-size:12px;color:#b6c4d7;line-height:1.3}
:is(#research,#app-preferences) .provider-card-state{font-size:11px;color:#efb45f;max-width:85px;text-align:right;line-height:1.2}
:is(#research,#app-preferences) .provider-card-state[data-ready=true]{color:#80c6be}
:is(#research,#app-preferences) .provider-free-row{display:flex;align-items:center;gap:8px;font-size:13px;color:#80c6be;padding:8px 0 12px}
:is(#research,#app-preferences) .provider-free-row strong{margin-left:auto;font-weight:600}
:is(#research,#app-preferences) #research-provider-editor{width:min(420px,calc(100vw - 32px));max-height:calc(100dvh - 40px);overflow:auto;padding:20px;border:1px solid #40526a;border-radius:20px;background:#19212d;color:#edf3fa;box-shadow:0 18px 75px #0008;margin:auto;box-sizing:border-box}
:is(#research,#app-preferences) #research-provider-editor::backdrop{background:rgba(5,12,22,.70);backdrop-filter:blur(5px)}
:is(#research,#app-preferences) #research-provider-editor:not([open]),:is(#research,#app-preferences) #research-provider-form[hidden],:is(#research,#app-preferences) #research-extra-provider-form[hidden],:is(#research,#app-preferences) #research-provider-editor [hidden]{display:none!important}
:is(#research,#app-preferences) .provider-editor-heading{display:flex;align-items:center;justify-content:space-between;margin-bottom:15px}
:is(#research,#app-preferences) .provider-editor-heading h3{font-size:20px;margin:0}
:is(#research,#app-preferences) #research-provider-close{width:44px;height:44px;padding:0;font-size:24px;background:transparent;border:0;box-shadow:none}
:is(#research,#app-preferences) #research-provider-editor form{display:grid;gap:8px;margin:0}
:is(#research,#app-preferences) #research-provider-editor label{margin:4px 0 0;font-size:13px}
:is(#research,#app-preferences) #research-provider-editor input:not([type=checkbox]),:is(#research,#app-preferences) #research-provider-editor select{min-height:44px;width:100%;box-sizing:border-box;font-size:16px}
:is(#research,#app-preferences) .provider-key-row{display:flex;align-items:center;gap:6px}
:is(#research,#app-preferences) .provider-key-row input{flex:1;min-width:0}
:is(#research,#app-preferences) .provider-key-row button{flex:none;min-height:44px}
:is(#research,#app-preferences) #research-extra-key-link,:is(#research,#app-preferences) #research-provider-link{font-size:12px}
:is(#research,#app-preferences) #research-extra-save,:is(#research,#app-preferences) #research-provider-save{background:#416481;margin-top:8px;min-height:46px}
:is(#research,#app-preferences) .provider-remove{background:transparent;color:#f0a9a9;border:0;box-shadow:none;font-size:13px}
:is(#research,#app-preferences) .provider-editor-security{font-size:12px;color:#80c6be;text-align:center;margin:12px 0 0}
:is(#research,#app-preferences) #research-provider-editor .metric-note:empty{display:none}
:is(#research,#app-preferences) #research-health-panel{padding:14px;min-width:0}
:is(#research,#app-preferences) #research-health-panel>summary{font-weight:650;line-height:1.4}
:is(#research,#app-preferences) #research-health-overview{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:15px 0 12px}
:is(#research,#app-preferences) .health-metric{background:rgba(130,159,193,.09);border:1px solid rgba(160,180,207,.15);border-radius:13px;padding:13px;min-width:0;display:grid;gap:5px}
:is(#research,#app-preferences) .health-caption{font-size:12px;color:#b9c7d9;line-height:1.4}
:is(#research,#app-preferences) .health-number{font-size:27px;font-weight:680;letter-spacing:-.7px;font-variant-numeric:tabular-nums;line-height:1.1;overflow-wrap:anywhere}
:is(#research,#app-preferences) #research-provider-health{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr));gap:10px}
:is(#research,#app-preferences) .health-provider{border:1px solid rgba(160,180,207,.2);background:rgba(21,33,50,.46);border-radius:15px;padding:14px;min-width:0;display:grid;gap:12px}
:is(#research,#app-preferences) .health-header{display:flex;align-items:center;gap:10px;min-width:0}
:is(#research,#app-preferences) .health-brand{display:grid;place-items:center;width:36px;height:36px;border-radius:11px;background:rgba(148,170,202,.13);font-weight:750;font-size:19px;flex:none}
:is(#research,#app-preferences) .health-brand[data-provider=groq]{color:#ffad91}
:is(#research,#app-preferences) .health-brand[data-provider=google]{color:#a9c8ff}
:is(#research,#app-preferences) .health-name{display:grid;gap:3px;min-width:0;flex:1}
:is(#research,#app-preferences) .health-name strong{font-size:15px;line-height:1.2}
:is(#research,#app-preferences) .health-name small{font-size:12px;line-height:1.35;color:#b9c7d9;overflow-wrap:anywhere}
:is(#research,#app-preferences) .health-status{font-size:11px;line-height:1.25;font-weight:650;text-align:right;max-width:100px;color:#ecc28a}
:is(#research,#app-preferences) .health-status[data-state=ready]{color:#90d0cb}
:is(#research,#app-preferences) .health-status[data-state=unknown]{color:#c0ccdb}
:is(#research,#app-preferences) .health-line{display:flex;justify-content:space-between;align-items:baseline;gap:10px;font-size:13px;line-height:1.4}
:is(#research,#app-preferences) .health-line strong{font-variant-numeric:tabular-nums;text-align:right;font-size:13px}
:is(#research,#app-preferences) .health-track{height:6px;border-radius:6px;background:rgba(148,170,202,.15);overflow:hidden}
:is(#research,#app-preferences) .health-fill{height:100%;border-radius:6px;background:#84b6dc}
:is(#research,#app-preferences) .health-fill[data-state=limited]{background:#d6ac75}
:is(#research,#app-preferences) .health-message{margin:0;color:#c1ccda;font-size:12px;line-height:1.5}
:is(#research,#app-preferences) .health-provider .health-metrics{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;border-top:1px solid rgba(160,180,207,.15);padding-top:10px}
:is(#research,#app-preferences) .health-provider .health-metrics>div{display:grid;gap:3px}
:is(#research,#app-preferences) .health-provider .health-metrics strong{font-size:21px;font-variant-numeric:tabular-nums}
:is(#research,#app-preferences) #research-api-usage{margin-top:14px;display:grid;gap:7px}
:is(#research,#app-preferences) .research-health-technical{margin-top:14px;border-top:1px solid rgba(160,180,207,.18);padding-top:12px}
:is(#research,#app-preferences) .research-health-technical summary{font-size:13px;color:#c1ccda;cursor:pointer}
:is(#research,#app-preferences) .research-health-technical p{overflow-wrap:anywhere;line-height:1.45}
:is(#research,#app-preferences) #research-health-panel .metric-note:empty{display:none}
@media(max-width:400px){:is(#research,#app-preferences) #research-health-panel{padding:10px}:is(#research,#app-preferences) .health-provider{padding:12px}:is(#research,#app-preferences) .health-number{font-size:24px}}

/* Flat navigation: typography, icons and one active indicator instead of boxed tabs. */
.workspace-tabs,:is(#research,#app-preferences) .research-tabs{display:flex;align-items:stretch;gap:0;margin:4px 0 18px;padding:0;background:transparent;border:0;border-radius:0;box-shadow:none;overflow:visible}
.workspace-tabs>button,:is(#research,#app-preferences) .research-tabs>button{position:relative;flex:1 1 0;min-width:0;min-height:52px;margin:0;padding:10px 5px 13px;display:flex;align-items:center;justify-content:center;gap:6px;flex-wrap:nowrap;border:0!important;border-radius:0!important;background:transparent!important;box-shadow:none!important;font-size:13px;font-weight:500;line-height:1.25;white-space:normal;color:var(--muted,#aebdce);transition:color .15s}
.workspace-tabs>button[aria-current="page"],:is(#research,#app-preferences) .research-tabs>button[aria-selected="true"]{color:var(--text,#edf3fa)!important;font-weight:650;background:transparent!important}
.workspace-tabs>button::after,:is(#research,#app-preferences) .research-tabs>button::after{content:'';position:absolute;bottom:0;left:12%;right:12%;height:3px;border-radius:3px;background:transparent}
.workspace-tabs>button[aria-current="page"]::after,:is(#research,#app-preferences) .research-tabs>button[aria-selected="true"]::after{background:#79b8fa}
.workspace-tabs>button:hover,:is(#research,#app-preferences) .research-tabs>button:hover{color:var(--text,#edf3fa)}
.workspace-tabs>button:focus-visible,:is(#research,#app-preferences) .research-tabs>button:focus-visible{outline:2px solid #79b8fa;outline-offset:-3px}
.workspace-tabs>button svg,:is(#research,#app-preferences) .research-tabs>button svg{width:20px;height:20px;flex:none}
:is(#research,#app-preferences) .research-tabs .brain-tab-icon{color:#65aaff}
:is(#research,#app-preferences) #research-tab-inbox-count{font-size:11px;font-variant-numeric:tabular-nums}
:is(#research,#app-preferences) #research-tab-inbox-count:empty{display:none}
:is(#research,#app-preferences) .research-ai-activity{padding:0 4px 12px;margin:0 0 10px;border:0;background:none;box-shadow:none}
:is(#research,#app-preferences) #research-page-ai .workboard{grid-template-columns:1fr;margin:10px 0}
:is(#research,#app-preferences) #research-page-ai #research-activity-history h4{font-size:16px;margin-top:0}
:is(#research,#app-preferences) #research-page-ai #research-decisions-export{margin-top:12px}
@media(max-width:560px){.workspace-tabs>button,:is(#research,#app-preferences) .research-tabs>button{flex-direction:column;gap:5px;min-height:64px;font-size:12px;padding:7px 3px 11px}:is(#research,#app-preferences) #research-tab-inbox-count{position:absolute;top:4px;right:7px}}
@media(prefers-reduced-motion:reduce){.workspace-tabs>button,:is(#research,#app-preferences) .research-tabs>button{transition:none}}

#app-preferences{max-width:720px;margin:0 auto;padding:5px 0 28px}
#app-preferences .preferences-back{display:inline-flex;align-items:center;gap:5px;min-height:44px;color:var(--blue,#a4ccfa);text-decoration:none;font-size:15px}
#app-preferences .preferences-back svg{width:19px;height:19px}
#app-preferences h2{margin:10px 0 6px;font-size:27px;font-weight:600}
#app-preferences #preferences-content{display:grid;gap:12px;margin:18px 0}
#app-preferences #preferences-content>details,#app-preferences #preferences-content>.panel,#app-preferences #preferences-content>section,#app-preferences #preferences-content>#live-signal-options{margin:0!important;padding:14px!important;border:0!important;box-shadow:none!important;border-radius:16px;background:var(--surface,rgba(219,232,255,.07))}
#app-preferences #preferences-content>details>summary{font-size:15px;min-height:44px}
#app-preferences #preferences-content #live-signal-options{padding:0}
#app-preferences #preferences-content .workboard{display:block}
#app-preferences #preferences-content .work-lane{border:0;background:none}
#app-preferences #preferences-content .workspace-tabs{display:none}
body[data-preferences] nav[aria-label="Primary navigation"]{display:none!important}
body[data-preferences] main{padding-bottom:30px!important}
</style>
</head>
<body>
<div id="ota-maintenance-overlay" hidden role="status" aria-live="polite" style="position:fixed;inset:0;z-index:10000;background:#141517;color:#f5f5f5;display:grid;place-items:center;padding:24px;text-align:center"><div style="max-width:360px"><h2>Installing software update</h2><p>CAN capture is temporarily disabled whilst updates are installed.</p><p style="opacity:.65">Normal operation will resume automatically.</p></div></div>
<div class="site-top">
<header>
  <div class="brand">
    <div class="logo" aria-hidden="true"><svg viewBox="0 0 32 32" fill="none"><path d="M3 18h7l5-10 5 16 4-8h5" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/></svg></div>
    <div><h1>CAN Intelligence</h1><div class="subtitle">Transit CAN discovery system</div></div>
  </div>
  <button id="research-ai-indicator" type="button" aria-label="Research status; open Research Centre" title="Research status" style="margin-left:auto;flex:none;padding:0;background:transparent;box-shadow:none"></button>
  <button id="research-task-bell" type="button" aria-label="Research tasks: checking" title="Research tasks"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M18 8a6 6 0 0 0-12 0c0 7-3 7-3 9h18c0-2-3-2-3-9m-11 12a2 2 0 0 0 4 0"/></svg><span id="research-task-badge" hidden>0</span></button>
  <a href="/settings" aria-label="Settings" title="Settings" style="color:inherit;display:inline-flex;padding:8px;margin-left:auto"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M10 2h4l1 3 3 1 3-1 2 4-2 2v2l2 2-2 4-3-1-3 1-1 3h-4l-1-3-3-1-3 1-2-4 2-2v-2L1 9l2-4 3 1 3-1z"/><circle cx="12" cy="12" r="3"/></svg></a>
  <div class="header-status" role="status"><span id="clock">Connecting…</span></div>
</header>
</div>
<div class="task-finder-wrap"><button id="task-finder-open" type="button" aria-expanded="false" aria-controls="task-finder"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><circle cx="10" cy="10" r="6"/><path d="m14 14 6 6"/></svg><span>Find a function</span></button><div id="task-finder" hidden><label for="task-search">What would you like to do?</label><input id="task-search" type="search" placeholder="Fuel, updates, CAN recording…" autocomplete="off"><div id="task-results"></div></div></div><nav aria-label="Primary navigation">
  <button class="active" data-view="dashboard" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 10.5 12 3l9 7.5V21h-6v-7H9v7H3z"/></svg><span>Vehicle</span></button>
  <button data-view="signal-activity" aria-current="false" class="secondary-destination"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 12h4l3-8 5 16 3-8h5"/></svg><span>CAN monitor</span></button>
  <button data-view="discoveries" aria-current="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m12 3 9 5-9 5-9-5 9-5Zm-9 9 9 5 9-5M3 16l9 5 9-5"/></svg><span>CAN tools</span></button>
  <button data-view="parking-calibration" aria-current="false" class="secondary-destination"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" aria-hidden="true"><path d="M4 5h16v14H4zM8 5v5m4-5v3m4-3v5"/></svg><span>Calibration</span></button>
  <button data-view="interesting-places" aria-current="false" class="secondary-destination"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><path d="M20 9c0 6-8 12-8 12S4 15 4 9a8 8 0 1 1 16 0Z"/><circle cx="12" cy="9" r="2.5"/></svg><span>Places</span></button>
  <button data-view="research" aria-current="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><circle cx="10" cy="10" r="6"/><path d="m14 14 6 6"/></svg><span>Research</span></button>
</nav>
<main>
<section id="app-preferences" hidden><a href="/settings" class="preferences-back"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m15 5-7 7 7 7"/></svg><span>Settings</span></a><h2 id="preferences-title">Preferences</h2><p id="preferences-description" class="metric-note"></p><div id="preferences-content"></div></section>
  <section id="research" hidden><style>
#research-ai-indicator{display:inline-block;width:22px;height:22px;border:2px solid currentColor;border-right-color:transparent;border-radius:50%;vertical-align:middle;animation:research-spin 1.2s linear infinite paused;color:#808080}
#research-ai-indicator[hidden]{display:none!important}
@keyframes research-spin{to{transform:rotate(360deg)}}
@media(prefers-reduced-motion:reduce){#research-ai-indicator{animation:none;border-right-color:currentColor}}

#research{font-size:14px;line-height:1.45}
:is(#research,#app-preferences) .research-top{display:grid;grid-template-columns:minmax(0,1.05fr) minmax(0,1fr);gap:12px;align-items:stretch;margin:10px 0 16px}
:is(#research,#app-preferences) .research-card{min-width:0;padding:14px!important;margin:0!important;border-radius:16px}
:is(#research,#app-preferences) h2{font-size:22px;margin:0 0 8px}
:is(#research,#app-preferences) h3{font-size:16px;margin:8px 0}
:is(#research,#app-preferences) h4{font-size:14px;margin:12px 0 6px}
:is(#research,#app-preferences) p{margin:6px 0;overflow-wrap:anywhere}
:is(#research,#app-preferences) .metric-note{font-size:12px;line-height:1.45}
:is(#research,#app-preferences) [hidden]{display:none!important}
:is(#research,#app-preferences) .research-page{min-width:0}
:is(#research,#app-preferences) .research-heading{display:flex;align-items:center;justify-content:space-between;gap:8px}
:is(#research,#app-preferences) .research-heading h3{margin:0}
:is(#research,#app-preferences) .research-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,280px),1fr));gap:10px;align-items:start}
:is(#research,#app-preferences) .workboard{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:10px;margin:12px 0 16px}
:is(#research,#app-preferences) .work-lane{min-width:0;padding:14px;border:1px solid rgba(175,202,242,.22);border-radius:20px;background:linear-gradient(145deg,rgba(88,115,153,.16),rgba(21,27,39,.34));backdrop-filter:blur(14px)}
:is(#research,#app-preferences) .work-lane[data-owner="user"]{border-color:rgba(255,195,113,.40);background:linear-gradient(145deg,rgba(167,115,50,.13),rgba(28,25,27,.34))}
:is(#research,#app-preferences) .work-kicker{font-size:11px;letter-spacing:.08em;text-transform:uppercase;font-weight:650;display:flex;align-items:center;gap:7px;color:#a4ccfa}
:is(#research,#app-preferences) [data-owner="user"] .work-kicker{color:#ffd097}
:is(#research,#app-preferences) .work-kicker svg{width:16px;height:16px;flex:none}
:is(#research,#app-preferences) .work-title{font-size:17px;font-weight:600;margin:8px 0 4px;line-height:1.3}
:is(#research,#app-preferences) .work-note{font-size:13px;color:var(--muted);line-height:1.45}
:is(#research,#app-preferences) .work-counts{display:flex;gap:12px;flex-wrap:wrap;font-size:12px;color:var(--muted);padding-top:8px}
:is(#research,#app-preferences) button.research-ai-action{border:1px solid rgba(164,204,250,.42);background:rgba(116,159,223,.10);color:#dcecff;border-radius:22px;min-height:44px;font-weight:550;padding:8px 15px}
:is(#research,#app-preferences) button.research-user-action{border:1px solid rgba(255,195,113,.55);background:rgba(255,195,113,.17);color:#ffe0b7;border-radius:11px;min-height:44px;font-weight:600;padding:8px 15px}
:is(#research,#app-preferences) button.research-ai-action:disabled,:is(#research,#app-preferences) button.research-user-action:disabled{opacity:.5}
:is(#research,#app-preferences) .research-group-label{grid-column:1/-1;margin:12px 0 0;font-weight:600;font-size:14px;color:var(--muted)}
:is(#research,#app-preferences) .research-user-card{border-left:3px solid rgba(255,195,113,.6)}
:is(#research,#app-preferences) .research-ai-card{border-left:3px solid rgba(164,204,250,.5)}
@media(max-width:650px){:is(#research,#app-preferences) .workboard{grid-template-columns:1fr}}
:is(#research,#app-preferences) #research-objectives{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,250px),1fr));gap:8px}
:is(#research,#app-preferences) #research-objectives>button{grid-column:1/-1;justify-self:start}
:is(#research,#app-preferences) #research-objectives>.panel{margin:0!important;padding:12px!important;border-radius:14px}
:is(#research,#app-preferences) #research-objectives>.panel[data-selected="true"]{border-color:var(--accent);box-shadow:inset 3px 0 0 var(--accent)}
:is(#research,#app-preferences) #research-objectives>.panel>p{margin:5px 0}
:is(#research,#app-preferences) #research-objectives>.panel>button{margin-top:8px}
:is(#research,#app-preferences) #research-objectives{grid-template-columns:1fr}
:is(#research,#app-preferences) #research-objectives>.research-objective-row{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:start;gap:10px;padding:8px 12px!important}
:is(#research,#app-preferences) .research-objective-row>details{min-width:0;margin:0;padding:0;background:none;border:0;box-shadow:none}
:is(#research,#app-preferences) .research-objective-row summary{display:flex;align-items:center;gap:9px;list-style:none;min-height:44px;padding:3px 0;cursor:pointer}
:is(#research,#app-preferences) .research-objective-row summary::-webkit-details-marker{display:none}
:is(#research,#app-preferences) .research-objective-row summary::before{content:'›';font-size:22px;line-height:1;color:var(--muted);flex:none;transition:transform .15s ease}
:is(#research,#app-preferences) .research-objective-row details[open]>summary::before{transform:rotate(90deg)}
:is(#research,#app-preferences) .research-objective-heading{display:block;min-width:0}
:is(#research,#app-preferences) .research-objective-heading strong{display:block;font-size:15px;line-height:1.25;font-weight:600}
:is(#research,#app-preferences) .research-objective-heading .metric-note{margin:3px 0 0;font-size:11px;line-height:1.3;font-weight:400}
:is(#research,#app-preferences) #research-objectives>.research-objective-row>button{margin:0;min-width:74px;min-height:44px;align-self:start;padding:6px 10px}
:is(#research,#app-preferences) .research-objective-detail{padding:8px 0 6px 15px;border-top:1px solid rgba(180,205,240,.14);margin-top:6px}
@media(prefers-reduced-motion:reduce){:is(#research,#app-preferences) .research-objective-row summary::before{transition:none}}
:is(#research,#app-preferences) .research-page>details,:is(#research,#app-preferences) .research-page>.panel{margin:8px 0!important;padding:12px!important;border-radius:15px}
:is(#research,#app-preferences) details>summary{cursor:pointer;font-weight:600;padding:8px 0;min-height:36px}
:is(#research,#app-preferences) .research-form-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,175px),1fr));gap:10px}
:is(#research,#app-preferences) .research-form-grid>div{min-width:0}
:is(#research,#app-preferences) form label,:is(#research,#app-preferences) .research-form-grid label{display:block;margin:6px 0 4px}
:is(#research,#app-preferences) input:not([type=checkbox]),:is(#research,#app-preferences) select{width:100%;min-width:0;min-height:42px;font-size:16px}
:is(#research,#app-preferences) input[type=checkbox]{flex:none}
:is(#research,#app-preferences) button{min-height:40px;font-size:13px}
:is(#research,#app-preferences) #research-activity-history{margin-top:0!important}
:is(#research,#app-preferences) #research-activity-history svg{max-height:46px}
:is(#research,#app-preferences) #research-activity-history p{margin:7px 0 3px!important}
:is(#research,#app-preferences) #research-notice-popup{position:relative}
:is(#research,#app-preferences) pre{max-width:100%;overflow:auto}
:is(#research,#app-preferences) label.research-switch{display:flex;align-items:center;justify-content:space-between;gap:12px;font-size:14px;font-weight:600;color:var(--text);min-height:44px;cursor:pointer}
:is(#research,#app-preferences) input[type="checkbox"]{box-sizing:border-box;-webkit-appearance:none;appearance:none;display:inline-grid;place-content:center;position:relative;width:20px;height:20px;min-width:20px;min-height:20px;max-width:20px;max-height:20px;flex:0 0 20px;padding:0;margin:0;border:1px solid var(--muted);border-radius:5px;background:var(--surface-inset);box-shadow:none;vertical-align:middle;cursor:pointer}
:is(#research,#app-preferences) input[type="checkbox"]:checked{background:var(--accent);border-color:var(--accent)}
:is(#research,#app-preferences) input[type="checkbox"]:checked::before{content:"";display:block;width:6px;height:10px;border:solid #151515;border-width:0 2px 2px 0;transform:translateY(-1px) rotate(45deg)}
:is(#research,#app-preferences) input[type="checkbox"]:disabled{opacity:.5;cursor:not-allowed}
:is(#research,#app-preferences) label.research-check{display:flex!important;align-items:center;gap:10px;min-height:44px;margin:8px 0!important;font-size:13px;font-weight:500;color:var(--text);cursor:pointer}
:is(#research,#app-preferences) label.research-check span{flex:1;min-width:0;line-height:1.4}
:is(#research,#app-preferences) label.research-switch input[type="checkbox"]{display:block;width:46px;height:26px;min-width:46px;min-height:26px;max-width:46px;max-height:26px;flex:0 0 46px;border:1px solid var(--muted);border-radius:99px;background:var(--surface-inset)}
:is(#research,#app-preferences) label.research-switch input[type="checkbox"]::before{content:"";position:absolute;top:3px;left:3px;width:18px;height:18px;border:0;border-radius:50%;background:#e8e8e8;transform:none;transition:transform .15s ease}
:is(#research,#app-preferences) label.research-switch input[type="checkbox"]:checked{background:var(--accent);border-color:var(--accent)}
:is(#research,#app-preferences) label.research-switch input[type="checkbox"]:checked::before{transform:translateX(20px);background:#151515}
@media(prefers-reduced-motion:reduce){:is(#research,#app-preferences) label.research-switch input[type="checkbox"]::before{transition:none}}
:is(#research,#app-preferences) :focus-visible{outline:2px solid var(--blue,#83bff6);outline-offset:3px}
@media(max-width:600px){:is(#research,#app-preferences) .research-top{grid-template-columns:1fr;gap:8px;margin-bottom:10px}:is(#research,#app-preferences) .research-card{padding:12px!important}:is(#research,#app-preferences) h2{font-size:20px}:is(#research,#app-preferences) #research-objectives{grid-template-columns:1fr}:is(#research,#app-preferences) .research-grid{grid-template-columns:1fr}}
</style><h2>Research</h2><div id="research-notice-popup" hidden role="status" aria-live="polite" style="padding:12px;margin:12px 0;border:1px solid #478cff;border-radius:10px"><strong>Research needs your input</strong><p id="research-notice-question"></p><button type="button" id="research-notice-view">View question</button> <button type="button" id="research-notice-later">Later</button></div><div class="research-tabs" role="tablist" aria-label="Research sections"><button type="button" role="tab" id="research-tab-investigate" aria-controls="research-page-investigate" aria-selected="true" data-research-tab="investigate"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5M10.5 7.5v6m-3-3h6"/></svg><span>Investigate</span></button><button type="button" role="tab" id="research-tab-inbox" aria-controls="research-page-inbox" aria-selected="false" data-research-tab="inbox" tabindex="-1"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="5" y="4" width="14" height="17" rx="2"/><path d="M9 4V3h6v1M8 12l2 2 4-4m-6 7h8"/></svg><span>Your tasks</span> <span id="research-tab-inbox-count"></span></button><button type="button" role="tab" id="research-tab-evidence" aria-controls="research-page-evidence" aria-selected="false" data-research-tab="evidence" tabindex="-1"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 19V5m0 14h16M8 15l4-5 4 2 4-6"/><path d="M17 6h3v3"/></svg><span>Results</span></button><button type="button" role="tab" id="research-tab-ai" aria-controls="research-page-ai" aria-selected="false" data-research-tab="ai" tabindex="-1"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" class="brain-tab-icon"><path d="M12 18V5a3 3 0 0 0-5.6-1.5A4 4 0 0 0 4 10a4 4 0 0 0 1 7 4 4 0 0 0 7 1Zm0 0V5a3 3 0 0 1 5.6-1.5A4 4 0 0 1 20 10a4 4 0 0 1-1 7 4 4 0 0 1-7 1ZM7 8c0 2 1 3 3 3m-5 2c2 0 3 1 3 3m9-8c0 2-1 3-3 3m5 2c-2 0-3 1-3 3"/></svg><span>AI</span></button></div><div id="research-page-investigate" class="research-page" role="tabpanel" aria-labelledby="research-tab-investigate"><div class="research-choice-heading"><h3>Investigations <span id="research-selectable-count" class="metric-note"></span></h3></div><p id="research-selection-note" role="status" aria-live="polite"></p><div id="research-objectives"></div><button type="button" id="research-clear-priority">Use automatic priorities only</button></div><div id="research-page-inbox" class="research-page" role="tabpanel" aria-labelledby="research-tab-inbox" hidden><p id="research-task-summary" class="metric-note" role="status"></p><div id="research-notification-inbox" class="research-task-section"><h3>Answer questions <span id="research-inbox-count" class="metric-note"></span></h3><div id="research-observations"></div><details id="research-notification-preferences"><summary>Notification preferences</summary><label for="research-notice-limit">Maximum pop-ups per 24 hours</label><input id="research-notice-limit" type="number" min="0" max="100" step="1" value="2" disabled><p class="metric-note">0 disables pop-ups; unanswered questions remain in the inbox.</p><label for="research-notice-interval">Minimum time between pop-ups</label><select id="research-notice-interval" disabled><option value="1">1 minute</option><option value="5">5 minutes</option><option value="10">10 minutes</option><option value="15">15 minutes</option><option value="30">30 minutes</option><option value="60">1 hour</option><option value="120">2 hours</option><option value="240">4 hours</option><option value="360">6 hours</option><option value="720">12 hours</option><option value="1440">24 hours</option><option value="custom">Custom</option></select><input id="research-notice-custom-interval" type="number" min="1" max="1440" step="1" value="240" aria-label="Custom minimum interval in minutes" hidden disabled><button type="button" id="research-notice-save" disabled>Save notification preferences</button><p class="metric-note"><label class="research-check"><input type="checkbox" id="research-stationary-review"><span>I am off the road and reviewing research; allow notifications during this session.</span></label></p><p id="research-notice-note" class="metric-note" role="status"></p></details></div><div class="research-task-section"><h3>Perform a test</h3><div id="research-battery-task" class="panel research-user-card" style="padding:16px;margin:10px 0"><h4>Starter battery state of charge</h4><p class="metric-note">Check whether the van returns its battery charge percentage to CAN Intelligence. Park safely, apply the parking brake, keep the engine off and stop any manual CAN recording before testing. This is an on-demand diagnostic read, not a passive experiment.</p><p id="research-battery-task-state" role="status" aria-live="polite" class="metric-note">Checking test status…</p><label class="research-check"><input type="checkbox" id="research-battery-confirm"><span>I am safely parked and ready to perform the battery test.</span></label><button type="button" class="research-user-action" id="research-battery-start" disabled>Start test</button><p id="research-battery-task-note" class="metric-note" role="status"></p></div><details class="panel" id="fuel-calibration-panel" style="padding:16px;margin:10px 0"><summary><strong>Fuel level calibration</strong> <span id="fuel-task-label" class="metric-note"></span></summary><p class="metric-note">Start before refuelling. The Pi watches for a rise in fuel level automatically, even without a recording session.</p><p id="fuel-calibration-state" role="status">Loading…</p><button type="button" id="fuel-calibration-start">Start calibration</button> <button type="button" id="fuel-calibration-cancel" hidden>Cancel session</button><div id="fuel-calibration-receipt" hidden><p id="fuel-calibration-detected"></p><label>Exact litres added<input id="fuel-calibration-litres" type="number" min="0.01" max="200" step="0.01" inputmode="decimal"></label><label>Receipt date and time (UK)<input id="fuel-calibration-date" type="datetime-local"></label><button type="button" id="fuel-calibration-complete">Complete calibration</button> <button type="button" id="fuel-calibration-resume">Not a refuelling event</button></div><p class="metric-note" id="fuel-calibration-error" role="status"></p><div id="fuel-calibration-history"></div><p class="metric-note">Each completed session establishes a measured change in litres per raw count. Absolute fuel volume is not yet calibrated.</p></details><div id="research-experiments"><p class="metric-note">No tests available.</p></div></div><div class="research-task-section"><h3>Verify a reading</h3><div id="research-validation"></div></div></div><div id="research-page-evidence" class="research-page" role="tabpanel" aria-labelledby="research-tab-evidence" hidden><h3>Evidence collected automatically</h3><details class="panel"><summary>FORScan reference measurements</summary><p class="metric-note">Historical diagnostic snapshots. Not time-aligned with passive CAN recordings; do not treat as validation.</p><div id="research-diagnostic-references"></div><h4>Timestamped reference series</h4><div id="research-aligned-references"></div><p class="metric-note">Import a normalised CSV via the local SSH tunnel with automatic discovery disabled. Columns: timestamp,request_id,did,value,unit. Use an explicit timezone and independently synchronised clocks.</p><input type="file" id="research-reference-file" accept=".csv,text/csv"><button type="button" id="research-reference-import">Import reference series</button><p id="research-reference-note" role="status" class="metric-note"></p></details><details class="panel"><summary>Historical experiment comparisons</summary><div id="research-historical-comparison"></div></details><details class="panel"><summary>Saved CAN recordings</summary><div id="research-evidence-library"></div></details><details class="panel"><summary>Candidate signal evidence</summary><p class="metric-note">Background analysis; no input required. Supporting range checks are not validation.</p><div id="research-hypothesis-assessments"></div></details><details class="panel"><summary>Analysis results and script reviews</summary><p class="metric-note">No vehicle action required. Review or share results if you wish.</p><div id="research-script-reviews"></div></details><h3>Verified discoveries</h3><div class="research-results-list" id="research-registered"></div></div><div id="research-page-ai" class="research-page" role="tabpanel" aria-labelledby="research-tab-ai" hidden><section id="research-activity-details" class="research-ai-activity"><div id="research-activity-history"></div></section><div class="workboard" aria-label="Research work status"><section class="work-lane" data-owner="system"><div class="work-kicker"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" aria-hidden="true"><path d="M4 7h16v10H4zM8 3v4m8-4v4M8 17v4m8-4v4"/><path d="M9 12h6"/></svg>Automatic activity</div><label class="research-switch research-inline-switch">Automatic research<input id="research-enable" type="checkbox" role="switch" disabled></label><div class="work-title" id="research-current-title">Waiting for status</div><p class="work-note" id="research-current-detail"></p></section></div><details class="panel" id="research-health-panel" open><summary>AI provider health and usage</summary><div id="research-health-overview"></div><div id="research-provider-health"></div><div id="research-api-usage"></div><details id="research-health-technical" class="research-health-technical"><summary>Technical details</summary><p id="research-provider-config" class="metric-note"></p><div id="research-health-models"></div><div id="research-health-accounting"></div></details></details><details class="panel"><summary>Recent investigation history</summary><div id="research-history"></div></details><details class="panel" id="research-settings-details"><summary>AI settings</summary><details class="research-status-detail"><summary>Technical status</summary><div class="research-top"><div class="panel research-card"><h3 id="research-title">Loading…</h3><p id="research-description" role="status" aria-live="polite"></p><p class="metric-note" id="research-count"></p></div><div class="panel research-card"><div class="research-heading"><h3>Research agent</h3><span id="research-ai-state" class="metric-note">Waiting</span></div><p id="research-ai-activity" role="status" aria-live="polite">Waiting for the research service.</p><p id="research-ai-budget" class="metric-note"></p></div></div></details><details id="research-advanced-settings" class="panel" open><summary>AI providers</summary><div class="provider-card-header"><h3>AI providers</h3><button type="button" id="research-provider-add" aria-label="Add AI provider" title="Add AI provider"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><circle cx="12" cy="12" r="9"/><path d="M12 7v10M7 12h10"/></svg></button></div><p class="metric-note">Automatically select the best available model</p><div id="research-provider-cards"></div><div class="provider-free-row"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="m12 3 8 3v6c0 5-8 9-8 9S4 17 4 12V6zM8 12l3 3 5-6"/></svg><span>Free-only mode</span><strong id="research-pool-free-state">Enabled</strong></div><dialog id="research-provider-editor" aria-labelledby="research-provider-editor-title"><div class="provider-editor-heading"><h3 id="research-provider-editor-title">AI provider</h3><button type="button" id="research-provider-close" aria-label="Close settings">×</button></div><form id="research-provider-form" autocomplete="off"><label for="research-provider-type">Provider</label><select id="research-provider-type"><option value="openrouter">OpenRouter</option><option value="openai">OpenAI</option><option value="anthropic">Anthropic Claude</option></select><p class="metric-note"><a id="research-provider-link" href="https://openrouter.ai/keys" target="_blank" rel="noopener noreferrer">Obtain an API key</a></p><label for="research-provider-model">Model identifier</label><input id="research-provider-model" type="text" maxlength="160" autocomplete="off" list="research-provider-model-options" required><datalist id="research-provider-model-options"></datalist><button type="button" id="research-provider-model-refresh" disabled>Refresh models</button><p id="research-provider-model-note" class="metric-note" role="status"></p><label for="research-provider-key">API key</label><input id="research-provider-key" type="password" autocomplete="new-password" maxlength="2048" placeholder="Leave blank to retain existing key"><label class="research-check"><input id="research-provider-paid" type="checkbox"><span>Explicitly authorise paid API requests</span></label><label for="research-provider-daily-limit">Daily request limit (UTC, 0 = unlimited free requests)</label><input id="research-provider-daily-limit" type="number" min="0" max="1000000" step="1" value="0" required><fieldset id="research-paid-budget" hidden><legend>Paid budgets (£)</legend><label for="research-daily-budget">Daily budget (£)</label><input id="research-daily-budget" type="number" min="0" max="100000" step="0.01" value="0"><label for="research-monthly-budget">Monthly budget (£)</label><input id="research-monthly-budget" type="number" min="0" max="100000" step="0.01" value="0"><label for="research-request-reserve">Reserve per paid request (£)</label><input id="research-request-reserve" type="number" min="0" max="100000" step="0.01" value="0"><p class="metric-note">Reservations are not spending caps. Set provider-side limits.</p></fieldset><button type="submit" id="research-provider-save" disabled>Save provider settings</button><button type="button" id="research-provider-test" disabled>Test saved connection</button><p id="research-provider-test-note" class="metric-note" role="status"></p><p id="research-provider-admin-note" class="metric-note" role="status" aria-live="polite"></p></form><form id="research-extra-provider-form" hidden autocomplete="off"><label for="research-extra-provider" hidden>Provider</label><select id="research-extra-provider" hidden><option value="groq">Groq</option><option value="google">Google AI Studio</option></select><p><a id="research-extra-key-link" href="https://console.groq.com/keys" target="_blank" rel="noopener noreferrer">Obtain API key</a></p><label for="research-extra-model">Model</label><select id="research-extra-model"></select><label for="research-extra-key">API key</label><div class="provider-key-row"><input id="research-extra-key" type="password" maxlength="2048" autocomplete="new-password" placeholder="Paste API key"><button type="button" id="research-extra-reveal">Show</button></div><label for="research-extra-limit">Daily request limit (0 = unlimited)</label><input id="research-extra-limit" type="number" min="0" max="1000000" value="0" required><label class="research-check"><input id="research-extra-free-confirm" type="checkbox" required><span>Free account (billing disabled)</span></label><button type="submit" id="research-extra-save">Save</button><button type="button" id="research-extra-test">Test saved connection</button><p id="research-extra-test-note" class="metric-note" role="status"></p><button type="button" id="research-extra-remove" class="provider-remove">Remove provider</button><p id="research-extra-note" role="status" class="metric-note"></p></form><p class="provider-editor-security">Encrypted on Pi · Use trusted Wi-Fi</p></dialog></details><details class="panel"><summary>Analysis limits</summary><form id="research-limit-form" style="margin-top:12px"><label for="research-limit">Maximum script executions per batch</label><input id="research-limit" type="number" min="1" step="1" value="3" inputmode="numeric" disabled><label class="research-check"><input id="research-unlimited" type="checkbox" disabled><span>Unlimited script executions</span></label><p class="metric-note">The agent may finish earlier when it reaches a conclusion. The daily AI request allowance and script safety limits still apply.</p><button id="research-limit-save" type="submit" disabled>Save setting</button><p id="research-limit-note" class="metric-note" role="status" aria-live="polite"></p></form></details></details><button type="button" id="research-decisions-export">Export AI decision history</button><p id="research-decisions-note" class="metric-note" role="status"></p><details id="research-exchange-panel" class="panel" style="padding:16px;margin:14px 0"><summary>Import or export research</summary><p class="metric-note">Use the local SSH tunnel described in AI settings. Export a bounded summary to share with another AI. Review its contents before sharing. Import only technical leads; these are unverified and must be individually approved.</p><button type="button" id="research-export" disabled>Export investigation knowledge</button><h4>Import technical leads</h4><input type="file" id="research-import-file" accept=".json,application/json" disabled><button type="button" id="research-import" disabled>Import leads for review</button><p class="metric-note">Disable automatic discovery before importing or approving leads. Approval permits the lead to be sent to the configured AI provider. No CAN decoder is automatically registered.</p><p id="research-exchange-note" class="metric-note" role="status"></p><div id="research-imported-leads"></div></details></div></section>
  <section id="dashboard"><div class="workspace-tabs" aria-label="Vehicle views"><button type="button" data-workspace-view="dashboard" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 18a8 8 0 1 1 16 0M12 13l4-5M8 18h8"/><circle cx="12" cy="13" r="1"/></svg><span>Live dashboard</span></button><button type="button" data-workspace-view="parking-calibration" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 7h16M4 12h16M4 17h16"/><circle cx="8" cy="7" r="2" fill="var(--surface-raised,#263448)"/><circle cx="16" cy="12" r="2" fill="var(--surface-raised,#263448)"/><circle cx="10" cy="17" r="2" fill="var(--surface-raised,#263448)"/></svg><span>Calibration</span></button><button type="button" data-workspace-view="interesting-places" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 10c0 6-8 11-8 11S4 16 4 10a8 8 0 1 1 16 0Z"/><circle cx="12" cy="10" r="2.5"/></svg><span>Saved places</span></button></div>
    <div class="overview-top">
      <div><div class="eyebrow">Ford Transit · 2014</div><h2>Dashboard</h2></div>
      <div class="overview-mode"><span class="dot" id="overview-mode-dot"></span><strong id="selected-mode">Checking</strong><span>·</span><span id="refresh-state">Connecting</span></div>
    </div>
    <section class="glass" style="padding:16px;margin:16px 0" id="live-signal-panel"><div class="traffic-head"><h3>Live gauges</h3><button type="button" id="live-signal-customise">Choose gauges</button></div><div id="live-signal-widgets" class="diagnostic-overview-grid"></div><div id="live-signal-options" hidden></div><p class="metric-note" id="live-signal-status" role="status"></p></section>
    <div class="overview-hero">
      <div class="odo-block glass">
        <div class="metric-label">Odometer</div>
        <div class="odo-number" id="live-odometer">—</div>
        <div class="metric-note" id="live-odometer-note">Waiting for live HS-CAN 0x342</div>
      </div>
    </div>
    <div class="parking-panel glass" id="parking-panel">
      <div class="parking-head"><h3>Parking aid</h3><span class="metric-note" id="parking-state">Waiting for data</span></div>
      <div id="parking-preview" hidden><p class="metric-note">Virtual CAN only · simulated readings, not vehicle data.</p><label><input type="checkbox" id="parking-simulate"> Enable preview</label><div id="parking-preview-controls" hidden class="parking-values"><label>Outer L<input id="park-sim-0" type="range" min="0" max="31" value="0" style="width:100%"></label><label>Inner L<input id="park-sim-1" type="range" min="0" max="31" value="0" style="width:100%"></label><label>Inner R<input id="park-sim-2" type="range" min="0" max="31" value="0" style="width:100%"></label><label>Outer R<input id="park-sim-3" type="range" min="0" max="31" value="0" style="width:100%"></label></div></div>
      <div class="parking-body">
        <svg id="parking-overview-graphic" viewBox="0 0 320 590" role="img" aria-label="Transit front and rear parking proximity">
<path id="front-bar-0-0" d="M83.796 131.921 A112 112 0 0 1 116.012 111.000" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-0" d="M120.092 109.351 A112 112 0 0 1 157.800 102.022" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-0" d="M162.200 102.022 A112 112 0 0 1 199.908 109.351" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-0" d="M203.988 111.000 A112 112 0 0 1 236.204 131.921" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-0-1" d="M75.458 123.288 A124 124 0 0 1 111.516 99.871" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-1" d="M115.596 98.223 A124 124 0 0 1 157.800 90.020" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-1" d="M162.200 90.020 A124 124 0 0 1 204.404 98.223" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-1" d="M208.484 99.871 A124 124 0 0 1 244.542 123.288" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-0-2" d="M67.121 114.654 A136 136 0 0 1 107.020 88.744" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-2" d="M111.100 87.095 A136 136 0 0 1 157.800 78.018" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-2" d="M162.200 78.018 A136 136 0 0 1 208.900 87.095" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-2" d="M212.980 88.744 A136 136 0 0 1 252.879 114.654" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-0-3" d="M58.784 106.021 A148 148 0 0 1 102.525 77.616" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-3" d="M106.604 75.968 A148 148 0 0 1 157.800 66.016" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-3" d="M162.200 66.016 A148 148 0 0 1 213.396 75.968" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-3" d="M217.475 77.616 A148 148 0 0 1 261.216 106.021" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-0-4" d="M50.448 97.388 A160 160 0 0 1 98.029 66.489" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-4" d="M102.108 64.840 A160 160 0 0 1 157.800 54.015" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-4" d="M162.200 54.015 A160 160 0 0 1 217.892 64.840" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-4" d="M221.971 66.489 A160 160 0 0 1 269.552 97.388" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-0-5" d="M42.111 88.755 A172 172 0 0 1 93.533 55.362" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-5" d="M97.613 53.713 A172 172 0 0 1 157.800 42.014" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-5" d="M162.200 42.014 A172 172 0 0 1 222.387 53.713" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-3-5" d="M226.467 55.362 A172 172 0 0 1 277.889 88.755" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-6" d="M93.117 42.586 A184 184 0 0 1 157.800 30.013" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-6" d="M162.200 30.013 A184 184 0 0 1 226.883 42.586" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-1-7" d="M88.621 31.459 A196 196 0 0 1 157.800 18.012" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="front-bar-2-7" d="M162.200 18.012 A196 196 0 0 1 231.379 31.459" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-0" d="M83.796 458.079 A112 112 0 0 0 116.012 479.000" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-0" d="M120.092 480.649 A112 112 0 0 0 157.800 487.978" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-0" d="M162.200 487.978 A112 112 0 0 0 199.908 480.649" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-0" d="M203.988 479.000 A112 112 0 0 0 236.204 458.079" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-1" d="M75.458 466.712 A124 124 0 0 0 111.516 490.129" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-1" d="M115.596 491.777 A124 124 0 0 0 157.800 499.980" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-1" d="M162.200 499.980 A124 124 0 0 0 204.404 491.777" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-1" d="M208.484 490.129 A124 124 0 0 0 244.542 466.712" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-2" d="M67.121 475.346 A136 136 0 0 0 107.020 501.256" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-2" d="M111.100 502.905 A136 136 0 0 0 157.800 511.982" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-2" d="M162.200 511.982 A136 136 0 0 0 208.900 502.905" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-2" d="M212.980 501.256 A136 136 0 0 0 252.879 475.346" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-3" d="M58.784 483.979 A148 148 0 0 0 102.525 512.384" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-3" d="M106.604 514.032 A148 148 0 0 0 157.800 523.984" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-3" d="M162.200 523.984 A148 148 0 0 0 213.396 514.032" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-3" d="M217.475 512.384 A148 148 0 0 0 261.216 483.979" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-4" d="M50.448 492.612 A160 160 0 0 0 98.029 523.511" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-4" d="M102.108 525.160 A160 160 0 0 0 157.800 535.985" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-4" d="M162.200 535.985 A160 160 0 0 0 217.892 525.160" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-4" d="M221.971 523.511 A160 160 0 0 0 269.552 492.612" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-0-5" d="M42.111 501.245 A172 172 0 0 0 93.533 534.638" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-5" d="M97.613 536.287 A172 172 0 0 0 157.800 547.986" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-5" d="M162.200 547.986 A172 172 0 0 0 222.387 536.287" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-3-5" d="M226.467 534.638 A172 172 0 0 0 277.889 501.245" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-6" d="M93.117 547.414 A184 184 0 0 0 157.800 559.987" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-6" d="M162.200 559.987 A184 184 0 0 0 226.883 547.414" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-1-7" d="M88.621 558.541 A196 196 0 0 0 157.800 571.988" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<path id="park-bar-2-7" d="M162.200 571.988 A196 196 0 0 0 231.379 558.541" fill="none" stroke="#8692a0" stroke-opacity=".30" stroke-width="6"/>
<image x="83" y="128" width="154" height="334" xmlns:xlink="http://www.w3.org/1999/xlink" xlink:href="data:image/png;base64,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"/>
</svg>
        <div class="parking-values"><div><small>Outer L</small><strong id="park-distance-0">—</strong><small id="park-raw-0">—</small></div><div><small>Inner L</small><strong id="park-distance-1">—</strong><small id="park-raw-1">—</small></div><div><small>Inner R</small><strong id="park-distance-2">—</strong><small id="park-raw-2">—</small></div><div><small>Outer R</small><strong id="park-distance-3">—</strong><small id="park-raw-3">—</small></div></div>
      </div>
      <p class="metric-note parking-note"><span id="parking-distance-method">Uncalibrated estimate</span> · Experimental. Use factory warnings and direct observation. Zero does not establish clearance.</p>
    </div>

    <section class="glass" style="padding:16px;margin:16px 0" id="fuel-calibration-overview" hidden><h3>Fuel calibration</h3><p id="fuel-calibration-summary" class="metric-note"></p><button type="button" id="fuel-calibration-open">Open calibration</button></section>
    <section id="diagnostic-overview" hidden><h3>Confirmed signals</h3><div id="diagnostic-overview-list" class="diagnostic-overview-grid"></div><p class="metric-note">Last confirmed or manually tested readings · not live</p></section>
    <details class="overview-detail">
      <summary>Technical details · parked use</summary>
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

      <div class="status-row"><span>USB adapter</span><span id="usb-detail">—</span></div>
      <div class="status-row"><span>Linux interface</span><span id="interface">—</span></div>
      <div class="status-row"><span>Interface state</span><span id="can-detail">—</span></div>
      <div class="status-row"><span>Database captures</span><span id="captures">—</span></div>
      <a href="/api/diagnostics/receivers" target="_blank" rel="noopener">Receiver diagnostics ↗</a>
    </details>
  </section>

  <section id="interesting-places" hidden><div class="workspace-tabs" aria-label="Vehicle views"><button type="button" data-workspace-view="dashboard" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 18a8 8 0 1 1 16 0M12 13l4-5M8 18h8"/><circle cx="12" cy="13" r="1"/></svg><span>Live dashboard</span></button><button type="button" data-workspace-view="parking-calibration" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 7h16M4 12h16M4 17h16"/><circle cx="8" cy="7" r="2" fill="var(--surface-raised,#263448)"/><circle cx="16" cy="12" r="2" fill="var(--surface-raised,#263448)"/><circle cx="10" cy="17" r="2" fill="var(--surface-raised,#263448)"/></svg><span>Calibration</span></button><button type="button" data-workspace-view="interesting-places" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 10c0 6-8 11-8 11S4 16 4 10a8 8 0 1 1 16 0Z"/><circle cx="12" cy="10" r="2.5"/></svg><span>Saved places</span></button></div><p class="metric-note">Locations saved with B2. Coordinates stay on the Pi unless you open a map link.</p><button type="button" id="places-refresh">Refresh</button><div id="places-list" class="panel" style="margin-top:14px" aria-live="polite"></div></section>
  <section id="discoveries" hidden><div class="workspace-tabs" aria-label="CAN tools"><button type="button" data-workspace-view="discoveries" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="6" height="6" rx="1"/><rect x="14" y="4" width="6" height="6" rx="1"/><rect x="4" y="14" width="6" height="6" rx="1"/><rect x="14" y="14" width="6" height="6" rx="1"/></svg><span>Signal library</span></button><button type="button" data-workspace-view="signal-activity" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 12h4l3-7 4 14 3-7h4"/></svg><span>CAN monitor</span></button></div>
    
    
    
    <details class="panel compact-tool" open><summary>Live signals and gauges</summary><div id="live-signal-discoveries">Loading…</div></details>
    
    
    <details class="panel discoveries-panel compact-tool"><summary>Registered signals <span class="metric-note" id="manual-discovery-count">Loading…</span></summary>
      <div class="panel-body">
        <label>Find a discovery<input id="manual-discovery-search" type="search" placeholder="Search names, CAN IDs or categories" autocomplete="off"></label>
        <div id="manual-discovery-list" aria-live="polite"><div class="metric-note">Loading manually registered discoveries…</div></div>
      </div>
    </details>
<details class="panel" id="can-advanced-tools"><summary>Advanced diagnostics</summary><p class="metric-note">Request readings directly from the van's computers. Parked use only; separate approval is required.</p><details class="diagnostic-lab" id="diagnostic-lab"><summary>Request a diagnostic reading</summary><p class="metric-note">Manual tests require the local SSH administration tunnel and explicit one-use confirmation. Attend the safely parked vehicle with the parking brake applied, engine off and ignition on. Each test briefly pauses HS-CAN capture. Saved readings are not transmission approvals.</p><div id="diagnostic-candidates">Loading…</div></details><details id="transmission-safety-panel" class="panel" style="padding:16px;margin:14px 0"><summary>Permission to send messages to the van</summary><p>Normally the Pi only listens to messages already travelling around the van. Some diagnostic tests need to send a question to a vehicle computer to request a reading.</p><p class="metric-note">This list records which requests have been explicitly approved and under what conditions. A saved reading does not grant permission to send it again. The AI cannot send messages automatically. Manual tests still require your confirmation and the vehicle must be safely parked.</p><p id="transmission-safety-note" role="status" class="metric-note">Connect using the local SSH tunnel to see the permissions and past requests.</p><button id="transmission-safety-refresh" type="button">Refresh permissions and history</button><h4>Approved requests</h4><div id="transmission-safety-approvals"></div><h4>Recent request history</h4><div id="transmission-safety-audit"></div></details></details>
  </section>

  <section id="signal-activity" hidden><div class="workspace-tabs" aria-label="CAN tools"><button type="button" data-workspace-view="discoveries" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="6" height="6" rx="1"/><rect x="14" y="4" width="6" height="6" rx="1"/><rect x="4" y="14" width="6" height="6" rx="1"/><rect x="14" y="14" width="6" height="6" rx="1"/></svg><span>Signal library</span></button><button type="button" data-workspace-view="signal-activity" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 12h4l3-7 4 14 3-7h4"/></svg><span>CAN monitor</span></button></div>
    <div class="panel session-panel" style="margin-bottom:14px">
      <div class="panel-body">
        
        
        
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
        <details id="manual-noise-details" style="margin-top:8px">
          <summary>Background exclusions</summary><button id="manual-noise-reset" class="signal-activity-filter-button" type="button">Reset all exclusions</button>
          <div id="manual-noise-list" class="metric-note" style="margin-top:10px" aria-live="polite">Loading exclusions…</div>
        </details>
      </div>
    </div>
  </section>

  
  <footer><span id="updated">Waiting for first update</span></footer>
<section id="parking-calibration" hidden><div class="workspace-tabs" aria-label="Vehicle views"><button type="button" data-workspace-view="dashboard" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 18a8 8 0 1 1 16 0M12 13l4-5M8 18h8"/><circle cx="12" cy="13" r="1"/></svg><span>Live dashboard</span></button><button type="button" data-workspace-view="parking-calibration" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 7h16M4 12h16M4 17h16"/><circle cx="8" cy="7" r="2" fill="var(--surface-raised,#263448)"/><circle cx="16" cy="12" r="2" fill="var(--surface-raised,#263448)"/><circle cx="10" cy="17" r="2" fill="var(--surface-raised,#263448)"/></svg><span>Calibration</span></button><button type="button" data-workspace-view="interesting-places" ><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 10c0 6-8 11-8 11S4 16 4 10a8 8 0 1 1 16 0Z"/><circle cx="12" cy="10" r="2.5"/></svg><span>Saved places</span></button></div>
 <div class="panel compact-tool"><h3>Fuel level calibration</h3><p class="metric-note">Start a refuelling test or enter receipt details in Research / Your tasks.</p><button type="button" id="fuel-calibration-task-link">Open fuel level test</button></div><details class="panel compact-tool" id="parking-calibration-heading"><summary>Parking sensors</summary><p id="cal-network-label" class="metric-note">Rear sensors · HS-CAN 0x22A</p>
 <div class="glass calibration-panel">
  <label for="cal-sensor">Sensor to calibrate</label> <select id="cal-sensor"><optgroup label="Rear sensors"><option value="0">Rear outer left</option><option value="1">Rear inner left</option><option value="2">Rear inner right</option><option value="3" selected>Rear outer right</option></optgroup><optgroup label="Front sensors · awaiting discovery"><option value="4">Front outer left</option><option value="5">Front inner left</option><option value="6">Front inner right</option><option value="7">Front outer right</option></optgroup></select>
  <svg id="cal-parking-graphic" class="cal-parking-graphic" viewBox="0 412 320 178" role="img" aria-label="Selected rear parking sensor, top-down view"></svg>
  <p id="cal-sensor-caption" class="metric-note cal-sensor-caption">Rear outer right</p>
  <div class="parking-head"><h3>Live proximity</h3><span class="metric-note" id="cal-live-state">Waiting for data</span></div>
  <div id="cal-live-value" class="cal-large">—</div>
  <div class="cal-track" role="meter" aria-label="Raw proximity" aria-valuemin="0" aria-valuemax="31" id="cal-meter"><div id="cal-fill"></div></div>
  <div class="cal-scale"><span>Far</span><span>Near</span></div>
  <p class="metric-note" id="cal-instructions">Park securely, engine off, ignition on and reverse selected. Place an object in front of the selected rear sensor, hold it still until stable, then snapshot the reading.</p>
  <button type="button" id="cal-snapshot" disabled>Snapshot reading</button>
 </div>
 <div class="glass calibration-panel"><h3>Measurements</h3><p class="metric-note">Snapshots are saved immediately. Enter the measured distance in centimetres now or after reconnecting. Repeat at several distances.</p><div id="cal-samples"></div></div>
 <div class="glass calibration-panel"><h3>Calibration curve</h3><p class="metric-note" id="cal-saved">No saved calibration</p><svg id="cal-plot" viewBox="0 0 320 180" role="img" aria-label="Saved distance calibration curve"><path d="M35 8V150H310" stroke="currentColor" opacity=".4" fill="none"/><text x="35" y="170" font-size="10" fill="currentColor">1</text><text x="298" y="170" font-size="10" fill="currentColor">30</text><text x="145" y="177" font-size="10" fill="currentColor">Raw code</text><text x="3" y="12" font-size="10" fill="currentColor">cm</text><g id="cal-plot-data"></g></svg><p class="metric-note">Requires at least three distinct non-saturated readings. The saved curve interpolates between measured codes only. Code 31 may be saturated. Each sensor has its own calibration. No extrapolation beyond measured codes.</p><button type="button" id="cal-save">Calculate &amp; save calibration</button></div>
 <p id="cal-feedback" class="metric-note" role="status" aria-live="polite"></p></details>
</section>
</main>

<script>
const $ = id => document.getElementById(id);
let otaMaintenanceBusy=false,otaMaintenanceSeen=false;
async function refreshOTAMaintenance(){
 if(otaMaintenanceBusy)return;otaMaintenanceBusy=true;
 try{
 const r=await fetch('/api/ota/maintenance',{cache:'no-store',signal:AbortSignal.timeout(2000)});
 if(!r.ok)return;
 const s=await r.json();
 $('ota-maintenance-overlay').hidden=!s.installing;
 if(s.installing)otaMaintenanceSeen=true;
 else if(otaMaintenanceSeen){location.reload();}
 }catch(e){}finally{otaMaintenanceBusy=false;}
}
refreshOTAMaintenance();setInterval(refreshOTAMaintenance,1000);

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
    if(preferencesActive)restorePreferences();
    const view = button.dataset.view;
    const target = $(view);
    if (!target) return;

    document.querySelectorAll('main > section').forEach(section => {
      section.hidden = section !== target;
    });

    document.querySelectorAll('nav [data-view]').forEach(item => {
      const primary=['parking-calibration','interesting-places'].includes(view)?'dashboard':view==='signal-activity'?'discoveries':view;
      const active=item.dataset.view===primary;
      item.classList.toggle('active',active);
      item.setAttribute('aria-current',active?'page':'false');
    });
    window.scrollTo({top:0,behavior:'instant'});
  });
});
document.querySelectorAll('[data-workspace-view]').forEach(b=>b.addEventListener('click',()=>document.querySelector('nav [data-view="'+b.dataset.workspaceView+'"]').click()));

let preferencesActive='',preferenceMounts=[];
function restorePreferences(){
 for(const item of preferenceMounts){item.anchor.replaceWith(item.node);if(item.wasHidden!==undefined)item.node.hidden=item.wasHidden;}
 preferenceMounts=[];preferencesActive='';delete document.body.dataset.preferences;
 $('app-preferences').hidden=true;
}
function showAppPreferences(key){
 const groups={
 ai:{title:'AI and research',description:'Manage automatic research, providers and analysis limits.',ids:['research-settings-details'],extra:['research-enable']},
 notifications:{title:'Notifications',description:'Choose when research can request your attention.',ids:['research-notification-preferences']},
 gauges:{title:'Dashboard',description:'Select live gauges and change their order.',ids:['live-signal-options']},
 can:{title:'CAN monitor',description:'Manage background exclusions. Choose the recording view before starting a recording.',ids:['manual-noise-details']},
 calibration:{title:'Vehicle calibration',description:'Adjust fuel and parking sensor calibration.',ids:['parking-calibration']}
 };
 const group=groups[key];if(!group)return;
 if(preferenceMounts.length)restorePreferences();
 preferencesActive=key;document.body.dataset.preferences=key;
 document.querySelectorAll('main > section').forEach(section=>section.hidden=section.id!=='app-preferences');
 setText('preferences-title',group.title);setText('preferences-description',group.description);
 const root=$('preferences-content');root.replaceChildren();
 const mount=(node)=>{if(!node)return;const anchor=document.createComment('settings control');node.before(anchor);preferenceMounts.push({node,anchor,wasHidden:node.hidden});root.append(node);node.hidden=false;if(node.tagName==='DETAILS')node.open=true;};
 if(key==='ai')mount($('research-enable').closest('label'));
 for(const id of group.ids)mount($(id));
 if(key==='gauges')refreshLiveSignals();
 if(key==='ai'||key==='notifications')refreshResearch();
 if(key==='can'){const link=document.createElement('a');link.href='/?preferences=recording';link.textContent='Recording view and grid options';link.className='preferences-back';root.append(link);refreshManualSessions();}
 window.scrollTo({top:0,behavior:'instant'});
}
function openAppPreferences(){
 const key=new URLSearchParams(location.search).get('preferences');
 if(key==='recording'){
 document.querySelector('nav [data-view="signal-activity"]').click();
 $('manual-analysis-mode-control').scrollIntoView({block:'center'});
 return;
 }
 if(key)showAppPreferences(key);
}

let researchBusy=false;
let researchFuelTaskStatus=null,lastResearchBadgeStatus=null;
let researchBatteryStatus=null,researchBatterySubmitting=false;
async function readResearchBatteryTask(){
 try{const res=await fetch('/api/battery/refresh',{cache:'no-store'});if(!res.ok)throw Error('Status unavailable');researchBatteryStatus=await res.json();}
 catch(e){researchBatteryStatus=null;}
 renderResearchBatteryTask();
}
function renderResearchBatteryTask(){
 const s=researchBatteryStatus,confirm=$('research-battery-confirm'),button=$('research-battery-start');
 const running=!!s?.running,waiting=Number(s?.retry_after_seconds)||0;
 confirm.disabled=!s||running||researchBatterySubmitting;
 button.disabled=!s||running||waiting>0||researchBatterySubmitting||!confirm.checked;
 button.textContent=running?'Reading battery…':s?.completed?'Repeat test':'Start test';
 let message='Test status unavailable. Try again shortly.';
 if(s){if(running)message='Reading the vehicle battery. Please leave the controls unchanged.';
 else if(s.completed)message='Last successful charge reading: '+Number(s.soc).toFixed(0)+'%'+(s.read_at?' · '+new Date(s.read_at).toLocaleString('en-GB'):'')+'.';
 else message='Awaiting first successful battery charge reading.';
 if(s.status&&!running)message+=' '+s.status+'.';
 if(waiting>0&&!running)message+=' Retry in '+waiting+' seconds.';}
 setText('research-battery-task-state',message);
}
$('research-battery-confirm').onchange=renderResearchBatteryTask;
$('research-battery-start').onclick=async()=>{
 if(researchBatterySubmitting||!$('research-battery-confirm').checked||!researchBatteryStatus||researchBatteryStatus.running)return;
 researchBatterySubmitting=true;renderResearchBatteryTask();setText('research-battery-task-note','');
 try{const res=await fetch('/api/battery/refresh',{method:'POST'});const data=await res.json();if(!res.ok)throw Error(data.error||'Battery test unavailable');$('research-battery-confirm').checked=false;}
 catch(e){setText('research-battery-task-note',e.message);}
 finally{researchBatterySubmitting=false;await readResearchBatteryTask();await refreshResearch();}
};
function researchTaskCounts(s,battery,fuel){
 const questions=(s.observations||[]).length;
 const tests=(s.experiments||[]).filter(e=>!e.completed&&e.id!==s.active_run?.candidate_id).length+(battery&&!battery.completed&&!battery.running?1:0)+(fuel&&(fuel.pending||fuel.needsStart)?1:0);
 const measurements=(s.validation_candidates||[]).filter(c=>!c.registered&&!c.validation?.eligible).length;
 const approvals=(s.validation_candidates||[]).filter(c=>!c.registered&&c.validation?.eligible).length;
 return {questions,tests,measurements,approvals,total:questions+tests+measurements+approvals};
}
function renderResearchTaskBadge(s){
 lastResearchBadgeStatus=s;
 const badge=$('research-task-badge'),bell=$('research-task-bell');
 if(s.ready===false){badge.hidden=true;bell.title='Research task status unavailable';bell.setAttribute('aria-label',bell.title);return;}
 const c=researchTaskCounts(s,researchBatteryStatus,researchFuelTaskStatus);
 badge.textContent=String(c.total);badge.hidden=c.total===0;
 bell.title=c.total?c.total+' research tasks waiting':'No research tasks waiting';
 bell.setAttribute('aria-label',bell.title);
 setText('research-tab-inbox-count',c.total?'('+c.total+')':'');
 setText('research-inbox-count',String(c.questions)+' pending');
 setText('research-task-summary',c.total?[
 c.questions?c.questions+' questions':'',c.tests?c.tests+' suggested tests':'',c.measurements?c.measurements+' measurements':'',c.approvals?c.approvals+' approvals':''
 ].filter(Boolean).join(' · '):'No tasks waiting.');
}
function renderResearchAgent(s){
 const objectives=s.objectives||[],selected=objectives.find(o=>o.id===s.selected_objective),current=objectives.find(o=>o.id===s.current_objective);
 const ready=s.ready!==false;
 const operation=s.current_operation||(s.script_active?'Running local analysis script':s.llm_active?'AI reviewing research':s.state==='experiment_analysis'?'Analysing completed experiment':'');
 const busy=!!operation||s.local_llm_active===true;
 const reason=!ready?'service unavailable':!s.enabled?'switched off':s.active_run?'hands-on test in progress':s.protection_reason||(!s.llm_configured?'AI provider not configured':s.scheduler_reason||'waiting for available work');
 const blocked=!ready||!s.enabled||!!s.protection_reason||!!s.active_run;
 setText('research-current-title',!blocked&&busy?(operation||'Local AI working'):'Stopped: '+reason);
 setText('research-current-detail',!blocked&&busy&&current?current.signal:'');
 setText('research-selectable-count',String(objectives.filter(o=>!['validated','rejected'].includes(o.state)).length));
 renderResearchTaskBadge(s);

 const assessments=$('research-hypothesis-assessments');
 if(assessments){assessments.replaceChildren();for(const a of (s.hypothesis_assessments||[])){const p=document.createElement('p');p.className='metric-note';p.textContent='Hypothesis '+a.hypothesis_id+' · '+a.state+' · '+a.supporting_windows+' supporting, '+a.contradictory_windows+' contradictory windows across '+a.captures+' captures';assessments.append(p);}if(!assessments.children.length)assessments.textContent='No range assessments recorded yet.';}

 const aligned=$('research-aligned-references');
 if(aligned){aligned.replaceChildren();for(const a of (s.aligned_references||[])){const p=document.createElement('p');p.className='metric-note';p.textContent=a.signal+' · '+a.did+' · '+a.samples+' samples · '+a.first+' – '+a.last;aligned.append(p);}}
 const importButton=$('research-reference-import');
 if(importButton)importButton.disabled=s.enabled!==false||s.ready===false||!['127.0.0.1','[::1]'].includes(location.hostname);

 const comparison=$('research-historical-comparison');
 if(comparison){
  comparison.replaceChildren();const data=s.historical_comparison;
  const note=document.createElement('p');note.className='metric-note';note.textContent=data?.description||'Waiting for research service.';comparison.append(note);
  for(const c of (data?.candidates||[])){
   const row=document.createElement('div');row.className='status-row';
   const info=document.createElement('div'),name=document.createElement('strong'),detail=document.createElement('div');
   name.textContent=(c.interface==='can0'?'HS':'MS')+' 0x'+c.can_id.toString(16).toUpperCase()+' · '+c.field;
   detail.className='metric-note';detail.textContent=c.condition+' · stage means: '+c.stage_means.map(v=>Number(v.toFixed(2))).join(' / ');
   info.append(name,detail);row.append(info);comparison.append(row);
  }
 }

 const references=$('research-diagnostic-references');
 if(references){
  references.replaceChildren();
  for(const ref of (s.diagnostic_references||[])){
   const row=document.createElement('div');row.className='status-row';
   const info=document.createElement('div'),name=document.createElement('strong'),note=document.createElement('div'),value=document.createElement('span');
   name.textContent=ref.channel;note.className='metric-note';
   note.textContent=ref.request_id+' / '+ref.did+' · '+(ref.date||'Reported observation')+' · '+ref.alignment;
   info.append(name,note);value.textContent=Number(ref.value.toFixed(3)).toLocaleString('en-GB')+' '+ref.unit;
   row.title=ref.source+' · '+ref.interpretation;row.append(info,value);references.append(row);
  }
 }

 const library=$('research-evidence-library');
 if(library){
  library.replaceChildren();
  for(const f of (s.evidence_library||[])){
   const row=document.createElement('div');row.className='status-row';
   const info=document.createElement('div'),name=document.createElement('strong'),note=document.createElement('div'),state=document.createElement('span');
   name.textContent=f.name;note.className='metric-note';note.textContent=f.condition;info.append(name,note);
   state.textContent=f.state==='indexing'&&f.size?Math.floor(100*f.indexed/f.size)+'%':f.state==='indexed'?f.frames.toLocaleString()+' frames':f.state;
   row.append(info,state);library.append(row);
  }
 }

 const thinking=s.llm_active===true,local=s.local_llm_active===true,script=s.script_active===true;
 const indicator=$('research-ai-indicator');indicator.hidden=false;indicator.style.color=thinking?'#478cff':local?'#ff9500':script?'#35ef60':'#808080';indicator.style.animationPlayState=thinking||local||script?'running':'paused';indicator.style.borderRightColor=thinking||local||script?'transparent':'currentColor';indicator.title=thinking?'Cloud AI thinking':local?'Local AI thinking':script?'Local research script running':'Research idle or paused';indicator.setAttribute('aria-label',indicator.title+'; open Research Centre');
 const label=thinking?'Cloud AI thinking':local?'Local AI thinking':script?'Running local script':s.state==='objective_testing'?'Investigating':s.state==='experiment_analysis'?'Comparing evidence':s.ready===false?(s.state==='starting'?'Starting':'Unavailable'):!s.enabled?'Disabled':s.state==='analysing'?'Local analysis':!s.llm_configured?'Setup required':'Waiting';
 setText('research-ai-state',label);
 setText('research-ai-activity',s.llm_activity||(label==='Starting'?'Waiting for the deferred research service.':'Research service unavailable.'));
 setText('research-ai-budget',(s.provider_cards||[]).map(c=>c.provider+': '+c.calls+' / '+(c.daily_limit||'Unlimited')).join(' · '));
}
$('research-clear-priority').onclick=()=>selectResearchObjective(0);
$('research-task-bell').onclick=()=>{document.querySelector('nav [data-view="research"]').click();selectResearchTab('inbox');};
$('research-reference-import').onclick=async()=>{
 const file=$('research-reference-file').files[0];if(!file||file.size>128*1024){setText('research-reference-note','Choose a CSV under 128 KiB.');return;}
 try{const res=await fetch('/api/research/exchange?references=1',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({csv:await file.text()})});const result=await res.json();if(!res.ok)throw Error(result.error||'Import failed');setText('research-reference-note','Reference series saved. Clock alignment remains unverified.');}catch(e){setText('research-reference-note',e.message);}
};
const researchProviderLinks={openrouter:'https://openrouter.ai/keys',openai:'https://platform.openai.com/api-keys',anthropic:'https://console.anthropic.com/settings/keys'};
let researchProviderFormLoaded=false,researchProviderFormBusy=false,researchProviderFormDirty=false;
let poolCards=[],poolEditable=false,poolEditor='';
const poolNames={groq:'Groq',google:'Google AI Studio',openrouter:'OpenRouter',openai:'OpenAI',anthropic:'Anthropic'};
const poolModels={groq:[['openai/gpt-oss-120b','GPT-OSS 120B'],['openai/gpt-oss-20b','GPT-OSS 20B']],google:[['gemini-2.5-flash','Gemini 2.5 Flash'],['gemini-2.5-flash-lite','Gemini 2.5 Flash-Lite'],['gemini-3-flash-preview','Gemini 3 Flash Preview']]};
function poolModelOptions(model){
 const provider=$('research-extra-provider').value,root=$('research-extra-model');root.replaceChildren();
 for(const [id,name] of poolModels[provider]||[]){const o=document.createElement('option');o.value=id;o.textContent=name;root.append(o);}
 if(model)root.value=model;
 $('research-extra-key-link').href=provider==='groq'?'https://console.groq.com/keys':'https://aistudio.google.com/api-keys';
}
function openPoolEditor(provider){
 if(researchProviderFormBusy)return;
 poolEditor=provider;
 setText('research-provider-editor-title',poolNames[provider]||provider);
 const dialog=$('research-provider-editor');if(!dialog.open)dialog.showModal();
 const extra=provider==='groq'||provider==='google';
 $('research-provider-form').hidden=extra;$('research-extra-provider-form').hidden=!extra;
 if(extra){
  const c=poolCards.find(x=>x.provider===provider);
  $('research-extra-provider').value=provider;poolModelOptions(c?.model);
  setText('research-extra-note','');
  $('research-extra-limit').value=c?.daily_limit??0;$('research-extra-key').value='';$('research-extra-key').type='password';$('research-extra-key').placeholder=c?'Leave blank to keep saved key':'Paste API key';$('research-extra-key').required=!c;setText('research-extra-reveal','Show');$('research-extra-free-confirm').checked=!!c;
  $('research-extra-remove').hidden=!c;
 }
}
function renderPoolCards(s){
 poolCards=Array.isArray(s.provider_cards)?s.provider_cards:[];
 const root=$('research-provider-cards');root.replaceChildren();
 const cards=['groq','google','openrouter'].map(provider=>poolCards.find(c=>c.provider===provider)||{provider,model:provider==='groq'?'openai/gpt-oss-120b':provider==='google'?'gemini-2.5-flash':'',state:s.ready===false?'Unavailable':'Add API key',paid:false});
 for(const c of poolCards)if(!cards.some(x=>x.provider===c.provider))cards.push(c);
 for(const c of cards){
  const button=document.createElement('button');button.type='button';button.className='provider-pool-card';
  const mark=document.createElement('span');mark.className='provider-mark';mark.dataset.provider=c.provider;mark.textContent=({groq:'g',google:'G',openrouter:'↔',openai:'O',anthropic:'A'})[c.provider]||'?';
  const body=document.createElement('span');body.className='provider-card-copy';const name=document.createElement('strong');name.textContent=poolNames[c.provider]||c.provider;const model=document.createElement('small');model.textContent=(poolModels[c.provider]||[]).find(x=>x[0]===c.model)?.[1]||(c.provider==='openrouter'&&!c.paid?'Automatic free model selection':c.model);body.append(name,model);
  const state=document.createElement('span');state.className='provider-card-state';state.dataset.ready=String(c.state==='Ready');state.textContent=c.state;
  button.append(mark,body,state);button.onclick=()=>openPoolEditor(c.provider);root.append(button);
 }

 $('research-pool-free-state').textContent=poolCards.some(c=>c.paid)?'Paid authorised':'Enabled';
 poolEditable=true;
 for(const el of $('research-extra-provider-form').elements)el.disabled=researchProviderFormBusy;
 $('research-extra-test').disabled=researchProviderFormBusy||s.enabled!==false;
}
$('research-provider-add').onclick=()=>openPoolEditor(!poolCards.some(c=>c.provider==='groq')?'groq':!poolCards.some(c=>c.provider==='google')?'google':'openrouter');
function closePoolEditor(){if(researchProviderFormBusy)return;const d=$('research-provider-editor');if(d.open)d.close();}
$('research-provider-close').onclick=closePoolEditor;
$('research-provider-editor').addEventListener('cancel',e=>{if(researchProviderFormBusy)e.preventDefault();});
$('research-provider-editor').addEventListener('close',()=>{poolEditor='';$('research-extra-key').value='';$('research-provider-key').value='';researchProviderFormDirty=false;});
async function saveProviderConfig(payload,note){
 for(let attempt=0;attempt<12;attempt++){
  const r=await fetch('/api/research/provider',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify(payload)});
  const data=await r.json();
  if(r.ok)return data;
  if(r.status!==409||data.code!=='research_draining')throw Error(data.error||'Could not save provider');
  setText(note,'Finishing current research…');
  await new Promise(resolve=>setTimeout(resolve,750));
 }
 throw Error('Research still busy. Try Save again.');
}
$('research-extra-provider').onchange=()=>{poolModelOptions();$('research-extra-key').value='';$('research-extra-remove').hidden=!poolCards.some(c=>c.provider===$('research-extra-provider').value);};
async function saveExtraPool(remove){
 if(researchProviderFormBusy)return;
 if(!remove&&$('research-extra-key').value&&location.protocol==='http:'&&!confirm('Send key over unencrypted local Wi-Fi?'))return;
 if(remove&&!confirm('Remove this provider and its key?'))return;
 researchProviderFormBusy=true;
 for(const el of $('research-extra-provider-form').elements)el.disabled=true;
 setText('research-extra-note','Saving…');
 try{
 await saveProviderConfig({provider:$('research-extra-provider').value,model:$('research-extra-model').value,key:$('research-extra-key').value,daily_limit:Number($('research-extra-limit').value),remove},'research-extra-note');
 $('research-extra-key').value='';$('research-provider-editor').close();
 }catch(e){setText('research-extra-note',e.message);}
 finally{researchProviderFormBusy=false;for(const el of $('research-extra-provider-form').elements)el.disabled=false;await refreshResearch();}
}
$('research-extra-provider-form').onsubmit=e=>{e.preventDefault();if($('research-extra-free-confirm').checked)saveExtraPool(false);};
$('research-extra-remove').onclick=()=>saveExtraPool(true);
$('research-extra-reveal').onclick=()=>{const field=$('research-extra-key'),show=field.type==='password';field.type=show?'text':'password';setText('research-extra-reveal',show?'Hide':'Show');};
poolModelOptions();
function updateResearchProviderForm(s){
 renderPoolCards(s);
 const allowed=true;
 const form=$('research-provider-form');
 for(const el of form.elements)el.disabled=!allowed||researchProviderFormBusy;
 $('research-provider-model-refresh').disabled=researchProviderFormBusy||s.enabled!==false||$('research-provider-type').value!=='openrouter';
 $('research-provider-test').disabled=researchProviderFormBusy||s.enabled!==false;
 if(!researchProviderFormDirty&&!researchProviderFormBusy&&s.provider_settings){
 const c=s.provider_settings;
 if(researchProviderLinks[c.provider])$('research-provider-type').value=c.provider;
 $('research-provider-model').value=c.model||'';
 $('research-provider-paid').checked=c.paid_authorised===true;
 $('research-provider-daily-limit').value=c.daily_limit??10;
 $('research-daily-budget').value=((c.daily_budget_pence||0)/100).toFixed(2);
 $('research-monthly-budget').value=((c.monthly_budget_pence||0)/100).toFixed(2);
 $('research-request-reserve').value=((c.reserve_pence||0)/100).toFixed(2);
 $('research-provider-link').href=researchProviderLinks[$('research-provider-type').value];
 researchProviderFormLoaded=true;
 }
 $('research-paid-budget').hidden=!$('research-provider-paid').checked;
}
$('research-provider-type').addEventListener('change',()=>{$('research-provider-link').href=researchProviderLinks[$('research-provider-type').value];$('research-provider-key').value='';$('research-provider-model').value='';$('research-provider-model-options').replaceChildren();$('research-provider-model-refresh').disabled=$('research-provider-type').value!=='openrouter';});
$('research-provider-form').addEventListener('input',()=>{researchProviderFormDirty=true;$('research-paid-budget').hidden=!$('research-provider-paid').checked;});
$('research-provider-form').addEventListener('submit',async event=>{
 event.preventDefault();if(researchProviderFormBusy)return;
 if($('research-provider-key').value&&location.protocol==='http:'&&!confirm('Send key over unencrypted local Wi-Fi?'))return;
 const paid=$('research-provider-paid').checked;
 if(paid&&!window.confirm('This authorises chargeable API requests. Your request limit is not a financial spending limit. Continue?'))return;
 researchProviderFormBusy=true;$('research-provider-save').disabled=true;
 try{
 await saveProviderConfig({provider:$('research-provider-type').value,model:$('research-provider-model').value,key:$('research-provider-key').value,paid_authorised:paid,daily_limit:Number($('research-provider-daily-limit').value),daily_budget_pence:Math.round(Number($('research-daily-budget').value)*100),monthly_budget_pence:Math.round(Number($('research-monthly-budget').value)*100),reserve_pence:Math.round(Number($('research-request-reserve').value)*100)},'research-provider-admin-note');
 researchProviderFormDirty=false;$('research-provider-editor').close();
 }catch(e){setText('research-provider-admin-note',e.message);}
 finally{$('research-provider-key').value='';researchProviderFormBusy=false;await refreshResearch();}
});
$('research-provider-model-refresh').addEventListener('click',async()=>{
 if(researchProviderFormBusy||$('research-provider-type').value!=='openrouter')return;
 researchProviderFormBusy=true;$('research-provider-model-refresh').disabled=true;
 try{
 const response=await fetch('/api/research/provider?models=1',{cache:'no-store'});const data=await response.json();if(!response.ok)throw Error(data.error||'Model list unavailable');
 const options=$('research-provider-model-options');options.replaceChildren();
 for(const model of (data.models||[])){
 if(!model.free&&!$('research-provider-paid').checked)continue;
 const option=document.createElement('option');option.value=model.id;option.label=model.name+' · '+(model.free?'Free':'Paid');options.append(option);
 }
 setText('research-provider-model-note',options.children.length+' eligible models found. Choose a model identifier, save it and test the connection. Paid options require saved paid authorisation.');
 }catch(e){setText('research-provider-model-note',e.message);}
 finally{researchProviderFormBusy=false;await refreshResearch();}
});
$('research-provider-test').addEventListener('click',async()=>{
 if(researchProviderFormBusy)return;
 if(researchProviderFormDirty){setText('research-provider-test-note','Save your changes before testing.');return;}
 if(!window.confirm('Send one test request to the saved provider? This uses one daily request and may incur a charge if paid usage is authorised.'))return;
 researchProviderFormBusy=true;
 try{
 const response=await fetch('/api/research/provider',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({test:true})});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Could not start connection test');
 setText('research-provider-test-note','Connection test running.');
 }catch(e){setText('research-provider-test-note',e.message);}
 finally{researchProviderFormBusy=false;await refreshResearch();}
});
$('research-extra-test').onclick=async()=>{if(researchProviderFormBusy)return;researchProviderFormBusy=true;try{const response=await fetch('/api/research/provider',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({test:true,provider:$('research-extra-provider').value})});const data=await response.json();if(!response.ok)throw Error(data.error||'Could not start connection test');setText('research-extra-test-note','Connection test running.');}catch(e){setText('research-extra-test-note',e.message);}finally{researchProviderFormBusy=false;await refreshResearch();}};
function renderResearchProviderTest(history){
 const item=(Array.isArray(history)?history:[]).find(item=>item.kind==='provider_test');
 if(item){const result=item.state==='running'?'Connection test running.':item.result||item.state;setText('research-provider-test-note',result);setText('research-extra-test-note',result);}
}
const healthInteger=n=>(Number(n)||0).toLocaleString('en-GB');
function healthElement(tag,cls,value){const el=document.createElement(tag);if(cls)el.className=cls;if(value!==undefined)el.textContent=String(value);return el;}
function healthLine(label,value){const row=healthElement('div','health-line');row.append(healthElement('span','health-caption',label),healthElement('strong','',value));return row;}
function healthMetric(label,value,detail){const el=healthElement('div','health-metric');el.append(healthElement('span','health-caption',label),healthElement('strong','health-number',value));if(detail)el.append(healthElement('span','health-caption',detail));return el;}
function healthProviderMessage(card,now){
 const outcome=String(card.latest_outcome||'');
 const remaining=Math.max(0,Number(card.retry_at||0)-now);
 const retry=remaining>0?' Retrying in about '+Math.ceil(remaining/60)+' min.':' Retrying automatically.';
 if(card.state==='Daily limit reached')return ['Daily limit reached','limited','The request limit you set has been reached. Resets at midnight UTC.'];
 if(card.state==='Cooling down'){
 if(outcome.includes('429')||outcome.toLowerCase().includes('rate limit'))return ['Temporarily limited','limited','The AI service is limiting requests.'+retry];
 if(outcome.includes('401')||outcome.includes('403'))return ['Connection issue','limited','The service rejected the connection. Check the saved key and account access.'+retry];
 if(outcome.includes('404'))return ['Model unavailable','limited','The AI model is unavailable. The app will try again when possible.'];
 if(outcome.includes('400'))return ['Request issue','limited','The service rejected a request.'+retry];
 return ['Temporarily paused','limited','The service is not responding normally.'+retry];
 }
 if(card.state==='Ready'){
 if(!card.latest_outcome)return ['Ready to try','unknown','Configured, but no response has been recorded yet.'];
 if(outcome==='Successful JSON response')return ['Available','ready','Ready to continue research.'];
 return ['Ready to retry','unknown','The last request had a problem. Another approved model may be available.'];
 }
 return ['Status unknown','unknown','Waiting for connection information.'];
}
function renderResearchUsage(usage,settings){
 const root=$('research-api-usage'),technical=$('research-health-accounting');root.replaceChildren();technical.replaceChildren();
 if(!usage?.today){root.append(healthElement('p','health-message','Usage information is not available yet.'));return;}
 const gbp=n=>new Intl.NumberFormat('en-GB',{style:'currency',currency:'GBP'}).format(n);
 const p=usage.today,m=usage.month;
 root.append(healthLine('Requests today (UTC)',healthInteger(p.calls)));
 if(m)root.append(healthLine('Requests this month',healthInteger(m.calls)));
 if(!p.paid_calls&&!m?.paid_calls){
 root.append(healthLine('Paid requests recorded','None'));
 root.append(healthElement('p','health-message','Free requests can still be subject to provider limits. Check your AI account for any actual charges.'));
 }else{
 root.append(healthLine('Paid requests today',healthInteger(p.paid_calls)),healthLine('Budget reserved today',gbp((p.reserved_gbp_micros||0)/1000000)));
 root.append(healthElement('p','health-message','Reserved budget is not actual expenditure. Check the provider dashboard for charges.'));
 }
 for(const [label,period,budget] of [['Today (UTC)',p,settings?.daily_budget_pence],['This month (UTC)',m,settings?.monthly_budget_pence]]){
 if(!period)continue;
 technical.append(healthElement('h4','',label));
 const lines=['Requests: '+healthInteger(period.calls)+' · Paid: '+healthInteger(period.paid_calls),'Reported input tokens: '+healthInteger(period.input_tokens),'Reported output tokens: '+healthInteger(period.output_tokens),'Reasoning tokens included in output: '+healthInteger(period.reasoning_tokens),'Requests without token totals: '+healthInteger(period.unknown_tokens),'Reserved budget: '+gbp((period.reserved_gbp_micros||0)/1000000)+' / '+gbp((budget||0)/100),'Paid requests without reported charges: '+healthInteger(period.unreported_paid)];
 if(period.reported_usd>0)lines.push('Provider-reported charges are stored in the original billing currency. Check the provider dashboard for actual charges.');
 for(const line of lines)technical.append(healthElement('p','metric-note',line));
 }
}
function renderResearchProviderHealth(items,serverTime,cards,usage){
 const root=$('research-provider-health'),overview=$('research-health-overview'),technical=$('research-health-models');root.replaceChildren();overview.replaceChildren();technical.replaceChildren();
 const list=Array.isArray(cards)?cards:[],now=Number(serverTime)||Math.floor(Date.now()/1000);
 overview.append(healthMetric('Providers ready',list.filter(c=>c.state==='Ready').length+' / '+list.length,'Available to try'),healthMetric('AI requests today',usage?.today?healthInteger(usage.today.calls):'Not available','Since midnight UTC'),healthMetric('Evidence actions today',healthInteger(list.reduce((a,c)=>a+(Number(c.evidence_actions_today)||0),0)),'Not confirmed discoveries'),healthMetric('Paid requests today',usage?.today?healthInteger(usage.today.paid_calls):'Not available','Recorded by the app'));
 if(!list.length)root.append(healthElement('p','health-message','No AI providers configured. Add a provider in AI settings to get started.'));
 for(const c of list){
 const [status,tone,message]=healthProviderMessage(c,now);
 const block=healthElement('div','health-provider'),header=healthElement('div','health-header');
 const brand=healthElement('span','health-brand',({groq:'G',google:'✦',openrouter:'↔',openai:'O',anthropic:'A'})[c.provider]||'AI');brand.dataset.provider=c.provider;brand.setAttribute('aria-hidden','true');
 const name=healthElement('div','health-name');name.append(healthElement('strong','',({groq:'Groq',google:'Google Gemini',openrouter:'OpenRouter',openai:'OpenAI',anthropic:'Anthropic'})[c.provider]||c.provider));
 const friendly=(poolModels[c.provider]||[]).find(x=>x[0]===(c.latest_model||c.model))?.[1];
 name.append(healthElement('small','',friendly||(c.provider==='openrouter'&&!c.paid?'Automatic free models':c.latest_model||c.model||'No model selected')));
 const badge=healthElement('span','health-status',status);badge.dataset.state=tone;header.append(brand,name,badge);block.append(header);
 const limit=Number(c.daily_limit)||0,calls=Number(c.calls)||0;
 block.append(healthLine('Requests today',healthInteger(calls)+(limit>0?' / '+healthInteger(limit):'')));
 if(limit>0){const track=healthElement('div','health-track'),fill=healthElement('div','health-fill');fill.style.width=Math.min(100,Math.max(0,calls/limit*100))+'%';fill.dataset.state=tone;track.append(fill);track.setAttribute('role','img');track.setAttribute('aria-label',healthInteger(calls)+' of '+healthInteger(limit)+' configured daily requests');block.append(track);}
 else block.append(healthElement('span','health-caption','No app-imposed daily limit'));
 const metrics=healthElement('div','health-metrics');
 for(const [label,val] of [['Successful requests',c.answered_today],['Evidence actions',c.evidence_actions_today]]){const cell=healthElement('div','');cell.append(healthElement('strong','',healthInteger(val)),healthElement('span','health-caption',label));metrics.append(cell);}
 block.append(metrics,healthElement('p','health-message',message));root.append(block);
 }
 const health=Array.isArray(items)?items:[];
 if(!health.length)technical.append(healthElement('p','metric-note','No model request history recorded.'));
 for(const item of health){const row=healthElement('p','');row.append(healthElement('strong','',item.model));const remaining=Math.max(0,Number(item.cooldown_until)-now);const detail=healthElement('span','metric-note',item.outcome+' · '+healthInteger(item.successes)+' / '+healthInteger(item.attempts)+' successful responses'+(remaining>0?' · Retry in '+Math.ceil(remaining/60)+' min':''));detail.style.display='block';row.append(detail);technical.append(row);}
}
function renderResearchActivityHistory(history,python){
 const root=$('research-activity-history');root.replaceChildren();
 const heading=document.createElement('h4');heading.textContent='Research activity · last 24 hours';root.append(heading);
 if(!history||!Array.isArray(history.llm)||!Array.isArray(history.script)){const p=document.createElement('p');p.className='metric-note';p.textContent='Activity history unavailable.';root.append(p);return;}
 const ns='http://www.w3.org/2000/svg',n=history.llm.length;
 if(n!==1440||history.script.length!==n||history.bucket_ms!==60000)return;
 for(const [label,values,color] of [['Cloud LLM requests',history.llm,'#478cff'],['Built-in local candidate tests',Array.isArray(history.built_in)&&history.built_in.length===n?history.built_in:Array(n).fill(0),'#a9baf5'],['Local Python scripts',history.script,'#80c6be']]){
 const total=values.reduce((a,b)=>a+Math.max(0,Math.min(60000,Number(b)||0)),0);
 const title=document.createElement('p');title.style.margin='12px 0 5px';title.textContent=label+' · '+Math.round(total/1000)+' seconds active';root.append(title);
 const chart=document.createElementNS(ns,'svg');chart.setAttribute('viewBox','0 0 360 42');chart.setAttribute('role','img');chart.setAttribute('aria-label',label+' activity during the past 24 hours');chart.style.width='100%';chart.style.display='block';
 const bg=document.createElementNS(ns,'rect');bg.setAttribute('width','360');bg.setAttribute('height','42');bg.setAttribute('rx','4');bg.setAttribute('fill','currentColor');bg.setAttribute('opacity','.055');chart.append(bg);
 // Group four minutes into one screen-friendly bar. Height indicates duration.
 for(let i=0;i<n;i+=4){const duration=values.slice(i,i+4).reduce((a,b)=>a+Math.max(0,Math.min(60000,Number(b)||0)),0);if(!duration)continue;const bar=document.createElementNS(ns,'rect');const h=Math.max(2,40*duration/240000);bar.setAttribute('x',String(i/4));bar.setAttribute('y',String(42-h));bar.setAttribute('width','1');bar.setAttribute('height',String(h));bar.setAttribute('fill',color);chart.append(bar);}
 root.append(chart);
 const axis=document.createElement('div');axis.style.display='flex';axis.style.justifyContent='space-between';axis.className='metric-note';
 for(const label of ['24h ago','18h','12h','6h','Now']){const tick=document.createElement('span');tick.textContent=label;axis.append(tick);}root.append(axis);
 }
 if(python){const block=document.createElement('div');block.className='panel';block.style.margin='12px 0';block.style.padding='12px';const title=document.createElement('strong');title.textContent='Python: '+python.state;const detail=document.createElement('p');detail.className='metric-note';detail.textContent=python.detail;const counts=document.createElement('p');counts.className='metric-note';counts.textContent=(python.queued||0)+' queued · '+(python.completed||0)+' completed · '+(python.failed||0)+' failed (all time)';block.append(title,detail,counts);root.append(block);}
 const note=document.createElement('p');note.className='metric-note';note.textContent='Bar height indicates active time in each four-minute period. Built-in candidate testing and Python are local analysis, not local AI inference. Local LLM inference is not used on this test machine.';root.append(note);
}
let researchLimitDirty=false;
function renderResearchLimit(s){
 const ready=s.ready!==false&&Number.isSafeInteger(s.max_executions)&&s.max_executions>=0;
 const unlimited=$('research-unlimited'),limit=$('research-limit'),save=$('research-limit-save');
 if(ready&&!researchLimitDirty){
 unlimited.checked=s.max_executions===0;
 if(!unlimited.checked)limit.value=String(s.max_executions);
 }
 unlimited.disabled=!ready||researchBusy;
 limit.disabled=!ready||researchBusy||unlimited.checked;
 save.disabled=!ready||researchBusy||!researchLimitDirty;
}
$('research-limit').addEventListener('input',()=>{researchLimitDirty=true;$('research-limit-save').disabled=false;setText('research-limit-note','Unsaved changes');});
$('research-unlimited').addEventListener('change',()=>{researchLimitDirty=true;$('research-limit').disabled=$('research-unlimited').checked;$('research-limit-save').disabled=false;setText('research-limit-note','Unsaved changes');});
$('research-limit-form').addEventListener('submit',async e=>{
 e.preventDefault();
 if(researchBusy)return;
 const max=$('research-unlimited').checked?0:Number($('research-limit').value);
 if(!Number.isSafeInteger(max)||max<0||(!$('research-unlimited').checked&&max<1)){setText('research-limit-note','Enter a positive whole number or select Unlimited.');return;}
 researchBusy=true;
 $('research-limit-save').disabled=true;$('research-limit').disabled=true;$('research-unlimited').disabled=true;$('research-enable').disabled=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({max_executions:max})});
 if(!response.ok)throw Error('Could not save setting');
 researchLimitDirty=false;setText('research-limit-note','Setting saved.');
 }catch(err){setText('research-limit-note',err.message);}
 finally{researchBusy=false;await refreshResearch();}
});
let researchExperimentsKey='';
async function researchRunAction(id,action,stage){
 if(researchBusy)return;
 researchBusy=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({run_id:id,run_action:action,run_stage:stage||''})});
 const data=await response.json();
 if(!response.ok)throw Error(data.error||'Experiment request failed');
 researchExperimentsKey='';
 }catch(e){window.alert(e.message);}
 finally{researchBusy=false;await refreshResearch();}
}
function renderResearchExperiments(items,run,enabled,serverTime){
 const list=Array.isArray(items)?items:[];
 const duration=run&&run.stage==='action'?1:10;
 const remaining=run&&run.stage!=='prepare'?Math.max(0,duration-Math.max(0,serverTime-run.since)):0;
 const key=JSON.stringify([list,run,enabled,remaining]);
 if(key===researchExperimentsKey)return;
 researchExperimentsKey=key;
 const root=$('research-experiments');const opened=new Set(Array.from(root.querySelectorAll('details[open]')).map(x=>x.dataset.candidate));root.replaceChildren();
 if(!list.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No additional hands-on tests currently requested.';root.append(p);return;}
 for(const item of list){
 const card=document.createElement('details');card.dataset.candidate=String(item.id);card.className='panel research-user-card';card.style.padding='16px';card.style.margin='10px 0';
 const active=run&&run.candidate_id===item.id;card.open=!!active||opened.has(card.dataset.candidate);
 const heading=document.createElement('summary');heading.textContent=item.name+(active?' · In progress':item.completed?' · Previously completed':' · Suggested test');card.append(heading);
 const desc=document.createElement('p');desc.className='metric-note';desc.textContent=item.summary;card.append(desc);
 const meta=document.createElement('p');meta.className='metric-note';meta.textContent=(item.interface==='can0'?'HS-CAN':'MS-CAN')+' · 0x'+Number(item.can_id).toString(16).toUpperCase()+' · Unverified candidate';card.append(meta);
 const requirement=document.createElement('p');requirement.className='metric-note';requirement.textContent='You need to be at the van with the engine off and CAN recording active. Allow about a minute or longer. Never perform this test while driving.';card.append(requirement);
 const steps=document.createElement('ol');for(const step of item.instructions||[]){const li=document.createElement('li');li.textContent=step;steps.append(li);}card.append(steps);
 const addButton=(label,fn,disabled)=>{const b=document.createElement('button');b.type='button';b.className='research-user-action';b.textContent=label;b.disabled=!!disabled;b.addEventListener('click',fn);card.append(b);};
 if(active){
 const p=document.createElement('p');p.setAttribute('role','status');
 const messages={prepare:'Preparation: park safely, apply the parking brake, select neutral and keep the engine off. Follow the preparation instructions above.',baseline:'Baseline: keep all controls unchanged.',action:'Controlled action: perform the specified test action above, without driving or starting the engine.',settle:'Settling: leave controls unchanged.'};
 p.textContent=messages[run.stage]||'Experiment active';if(remaining>0)p.textContent+=' Wait '+remaining+' seconds.';card.append(p);
 addButton(({prepare:'Ready',baseline:'Begin action',action:'Action completed',settle:'Finish experiment'})[run.stage]||'Continue',()=>researchRunAction(run.id,'next',run.stage),remaining>0);
 addButton('Cancel experiment',()=>researchRunAction(run.id,'cancel',run.stage),false);
 }else {
 const ready=document.createElement('label');ready.className='research-check';const confirm=document.createElement('input');confirm.type='checkbox';const text=document.createElement('span');text.textContent='I am safely parked, engine off, and ready to follow these instructions.';ready.append(confirm,text);card.append(ready);
 const start=document.createElement('button');start.type='button';start.className='research-user-action';start.textContent=item.completed?'Repeat test':'Start test';start.disabled=true;confirm.disabled=!enabled||!!run;confirm.onchange=()=>{start.disabled=!confirm.checked||!enabled||!!run;};start.onclick=()=>researchRunAction(item.id,'start','');card.append(start);
 const note=document.createElement('p');note.className='metric-note';note.textContent=!enabled?'Enable automatic discovery to run this controlled test.':run?'Finish or cancel the active experiment first.':'You perform the steps; the system records and analyses the readings.';card.append(note);
 }
 root.append(card);
 }
}
let researchObservationsKey='';
async function selectResearchObjective(id){
 if(researchBusy)return;
 researchBusy=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({selected_objective:id})});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Could not select investigation');
 setText('research-selection-note',id?'Priority saved.':'Automatic priorities restored.');
 }catch(e){setText('research-selection-note',e.message);}
 finally{researchBusy=false;await refreshResearch();}
}
const researchTabs=Array.from(document.querySelectorAll('[data-research-tab]'));
function selectResearchTab(name,focus=false){
 for(const button of researchTabs){
 const active=button.dataset.researchTab===name;
 button.setAttribute('aria-selected',String(active));button.tabIndex=active?0:-1;
 document.getElementById(button.getAttribute('aria-controls')).hidden=!active;
 if(active&&focus)button.focus();
 }
}
for(const [index,button] of researchTabs.entries()){
 button.addEventListener('click',()=>selectResearchTab(button.dataset.researchTab));
 button.addEventListener('keydown',event=>{
 let next;
 if(event.key==='ArrowRight')next=(index+1)%researchTabs.length;
 else if(event.key==='ArrowLeft')next=(index+researchTabs.length-1)%researchTabs.length;
 else if(event.key==='Home')next=0;
 else if(event.key==='End')next=researchTabs.length-1;
 else return;
 event.preventDefault();selectResearchTab(researchTabs[next].dataset.researchTab,true);
 });
}

const taskDestinations=[
 {name:'View live gauges and odometer',path:'Vehicle / Live dashboard',view:'dashboard',target:'live-signal-panel',terms:'speed rpm battery temperature telemetry mileage'},
 {name:'Choose dashboard gauges',path:'Vehicle / Live dashboard / Choose gauges',view:'dashboard',target:'live-signal-panel',click:'live-signal-customise',terms:'widgets add remove customise customize'},
 {name:'View parking aid',path:'Vehicle / Live dashboard / Parking aid',view:'dashboard',target:'parking-panel',terms:'reversing proximity obstacle'},
 {name:'Record and inspect CAN traffic',path:'CAN tools / CAN monitor',view:'signal-activity',terms:'raw frames messages bytes bits capture record start stop session'},
 {name:'Manage CAN background exclusions',path:'CAN tools / CAN monitor / Exclusions',view:'signal-activity',target:'manual-noise-details',terms:'hide noise repeating baseline unhide reset'},
 {name:'Browse recognised signals',path:'CAN tools / Signal library',view:'discoveries',target:'live-signal-discoveries',terms:'discoveries library confirmed'},
 {name:'Find registered signal definitions',path:'CAN tools / Signal library / Registered signals',view:'discoveries',target:'manual-discovery-search',terms:'manual discovery search can id'},
 {name:'Calibrate fuel level or enter receipt',path:'Research / Your tasks / Fuel level',view:'research',tab:'inbox',target:'fuel-calibration-panel',terms:'refuel litres petrol diesel sender queued fuel reading'},
 {name:'Calibrate parking sensors',path:'Vehicle / Calibration / Parking sensors',view:'parking-calibration',target:'parking-calibration-heading',terms:'distance cm reverse calibration curve'},
 {name:'View saved places',path:'Vehicle / Saved places',view:'interesting-places',terms:'gps locations filming map'},
 {name:'See what AI is doing now',path:'Research / AI',view:'research',tab:'ai',target:'research-current-title',terms:'current agent status selected focus queue'},
 {name:'Choose a research investigation',path:'Research / Investigate',view:'research',tab:'investigate',target:'research-objectives',terms:'llm select resume opportunity'},
 {name:'Answer questions or perform requested tests',path:'Research / Your tasks',view:'research',tab:'inbox',target:'research-observations',terms:'user inbox input questions hands on experiment measurements validation'},
 {name:'View historical recordings and FORScan references',path:'Research / Results',view:'research',tab:'evidence',target:'research-evidence-library',terms:'history evidence catalogue diagnostic reference import csv'},
 {name:'Review analysis and hypothesis results',path:'Research / Results',view:'research',tab:'evidence',target:'research-script-reviews',terms:'script confidence rejected disputed discoveries'},
 {name:'View AI decisions and usage',path:'Research / AI / Activity',view:'research',tab:'ai',target:'research-activity-details',terms:'logs history rationale budget api'},
 {name:'Configure AI provider and research limits',path:'Research / AI / Settings',view:'research',tab:'ai',target:'research-settings-details',terms:'openrouter key model budget scripts'},
 {name:'Request diagnostic readings and view permissions',path:'CAN tools / Signal library / Advanced diagnostics',view:'discoveries',target:'diagnostic-lab',terms:'forscan uds did safety register active permissions send messages'},
 {name:'Software updates',path:'Settings / Updates',url:'/settings',terms:'ota version install download release notes'},
 {name:'Wi-Fi and connection settings',path:'Settings / Wi-Fi',url:'/settings#networks',terms:'network hotspot address ssid connection'}
];
function renderTaskFinder(){
 const q=$('task-search').value.trim().toLowerCase().split(/\s+/).filter(Boolean);
 const matches=taskDestinations.filter(d=>q.every(w=>(d.name+' '+d.path+' '+d.terms).toLowerCase().includes(w)));
 const root=$('task-results');root.replaceChildren();
 for(const d of matches){
  const b=document.createElement('button');b.type='button';b.className='task-result';
  const title=document.createElement('strong'),path=document.createElement('small');title.textContent=d.name;path.textContent=d.path;b.append(title,path);
  b.onclick=()=>{closeTaskFinder();if(d.url){location.href=d.url;return;}document.querySelector('nav [data-view="'+d.view+'"]').click();if(d.tab)selectResearchTab(d.tab);const target=d.target&&$(d.target);if(target){if(target.tagName==='DETAILS')target.open=true;for(let p=target.parentElement;p;p=p.parentElement){if(p.tagName==='DETAILS')p.open=true;}if(d.click&&$('live-signal-options').hidden)$(d.click).click();target.scrollIntoView({block:'start'});}};root.append(b);
 }
 if(!matches.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No matching functions.';root.append(p);}
}
function closeTaskFinder(){$('task-finder').hidden=true;$('task-finder-open').setAttribute('aria-expanded','false');}
$('task-finder-open').onclick=()=>{if(!$('task-finder').hidden){closeTaskFinder();return;}$('task-finder').hidden=false;$('task-finder-open').setAttribute('aria-expanded','true');renderTaskFinder();$('task-search').focus();};
$('task-search').oninput=renderTaskFinder;
$('task-finder').onkeydown=e=>{if(e.key==='Escape'){closeTaskFinder();$('task-finder-open').focus();}};

let researchObjectiveRenderKey='';
function renderResearchObjectives(items,selected,enabled,ready,current){
 const key=JSON.stringify([items,selected,enabled,ready,current]);if(key===researchObjectiveRenderKey)return;researchObjectiveRenderKey=key;
 const root=$('research-objectives');const expanded=new Set(Array.from(root.querySelectorAll('details[open]')).map(d=>d.dataset.objective));root.replaceChildren();
 const names={queued:'Ready to select',researching:'In progress',testing:'Testing',waiting_user:'Needs your input',parked:'Paused',rejected:'Rejected',candidate:'Candidate',validated:'Validated'};
 const list=Array.isArray(items)?items:[];
 const byName=new Map(list.map(item=>[item.signal.toLowerCase(),item]));
 const ordered=list.slice().sort((a,b)=>(a.id===selected?-1:b.id===selected?1:0)||Number(!!b.progress?.runnable)-Number(!!a.progress?.runnable)||(a.progress?.rank||999)-(b.progress?.rank||999));
 let previous=-1;
 for(const item of ordered){
 const g=item.id===selected?0:1;
 if(g!==previous){const h=document.createElement('h4');h.className='research-group-label';h.textContent=g===0?'Your priority':'Automatic priorities';root.append(h);previous=g;}
 const card=document.createElement('div');card.className='panel research-objective-row research-ai-card';card.dataset.selected=String(item.id===selected);
 const detail=document.createElement('details');detail.dataset.objective=String(item.id);detail.open=expanded.has(detail.dataset.objective);
 const summary=document.createElement('summary');const heading=document.createElement('span');heading.className='research-objective-heading';const title=document.createElement('strong');title.textContent=(item.progress?.rank?item.progress.rank+'. ':'')+item.signal;heading.append(title);summary.append(heading);detail.append(summary);card.append(detail);
 const p=document.createElement('p');p.className='metric-note';const progress=item.progress||{};p.textContent=[item.id===current&&enabled?'Working now':progress.blocked||progress.stage||names[item.state],Number(progress.steps||0)+' steps',progress.stage==='Confirmed'?'':progress.supporting?progress.supporting+' supporting checks':''].filter(Boolean).join(' · ');heading.append(p);
 const body=document.createElement('div');body.className='research-objective-detail';detail.append(body);
 const goal=document.createElement('p');goal.textContent=item.goal;body.append(goal);
 const evidence=document.createElement('p');evidence.className='metric-note';evidence.textContent=(progress.sources||0)+' verified source documents · '+(progress.hypotheses||0)+' active candidates · '+(progress.tested||0)+' range-tested candidates · '+(progress.contradictory||0)+' contradictory checks. Steps and range agreement do not establish signal identity.';body.append(evidence);
 if(item.state==='waiting_user'){const input=document.createElement('p');input.className='metric-note';input.textContent='An answer is needed before this investigation can continue.';body.append(input);}
 if(item.state==='waiting_user'){const inbox=document.createElement('button');inbox.type='button';inbox.className='research-user-action';inbox.textContent='Your tasks';inbox.onclick=()=>$('research-tab-inbox').click();body.append(inbox);}
 const advice=item.advice||{};
 
 const missing=(Array.isArray(advice.requires)?advice.requires:[]).filter(name=>byName.get(name.toLowerCase())?.state!=='validated');
 if(missing.length){const prerequisites=document.createElement('p');prerequisites.className='metric-note';prerequisites.textContent='Consider first: '+missing.join(', ');body.append(prerequisites);}
 if(advice.baseline){const baseline=document.createElement('p');baseline.className='metric-note';baseline.textContent='AI research plan (no action required): '+advice.baseline;body.append(baseline);}
 const start=document.createElement('button');start.type='button';start.className='research-ai-action';start.textContent=item.state==='queued'?'Select':'Resume';start.setAttribute('aria-label',start.textContent+' '+item.signal);
 start.disabled=!ready||item.id===selected&&!['parked','candidate'].includes(item.state)||['validated','rejected'].includes(item.state);
 start.addEventListener('click',()=>{if(missing.length&&!window.confirm('Consider establishing '+missing.join(', ')+' first. Continue with '+item.signal+' anyway?'))return;selectResearchObjective(item.id);});card.append(start);
 root.append(card);
 }
}
let researchHistoryRenderKey='';
function renderResearchHistory(items){
 const key=JSON.stringify(items);if(key===researchHistoryRenderKey)return;researchHistoryRenderKey=key;
 const root=$('research-history');const opened=new Set(Array.from(root.querySelectorAll('details[open]')).map(el=>el.dataset.step));root.replaceChildren();
 const list=Array.isArray(items)?items:[];
 if(!list.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No recorded steps yet.';root.append(p);return;}
 for(const item of list){const card=document.createElement('details');card.dataset.step=String(item.id);card.open=opened.has(card.dataset.step);card.style.margin='8px 0';const heading=document.createElement('summary');heading.textContent='Step '+item.id+' · '+item.kind+' · '+item.state;card.append(heading);const date=document.createElement('p');date.className='metric-note';date.textContent=item.created_at+' UTC · Objective '+item.objective_id;card.append(date);if(item.reason){const reason=document.createElement('p');reason.className='work-note';reason.textContent='AI rationale (not validation): '+item.reason;card.append(reason);}const result=document.createElement('pre');result.style.whiteSpace='pre-wrap';result.style.overflowWrap='anywhere';result.textContent=item.result||'No result recorded.';card.append(result);root.append(card);}
}
async function submitResearchObservation(id,answer,share){
 if(researchBusy)return;
 researchBusy=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({observation_id:id,observation_answer:answer,observation_share:share})});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Could not save observation');
 researchObservationsKey='';
 }catch(e){window.alert(e.message);}
 finally{researchBusy=false;await refreshResearch();}
}
function renderResearchObservations(items){
 const list=Array.isArray(items)?items:[];
 const key=JSON.stringify(list);if(key===researchObservationsKey)return;researchObservationsKey=key;
 const root=$('research-observations');root.replaceChildren();
 if(!list.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No information needed at present.';root.append(p);return;}
 for(const item of list){
 const form=document.createElement('form');form.className='panel';form.style.padding='16px';form.style.margin='10px 0';
 const heading=document.createElement('strong');heading.textContent='Your input required · '+(item.kind==='battery_voltage'?'Independent voltage measurement':'Vehicle information');form.append(heading);
 const q=document.createElement('p');q.textContent=item.question;form.append(q);
 const field=document.createElement(item.kind==='battery_voltage'?'input':'select');
 field.required=true;field.setAttribute('aria-label','Independent observation');
 if(item.kind==='battery_voltage'){field.type='number';field.min='0';field.max='20';field.step='0.01';field.placeholder='Voltage (V)';}
 else{for(const pair of [['','Select an answer'],['yes','Yes'],['no','No']]){const opt=document.createElement('option');opt.value=pair[0];opt.textContent=pair[1];field.append(opt);}}
 form.append(field);
 const label=document.createElement('label');label.className='research-check';
 const consent=document.createElement('input');consent.type='checkbox';const consentText=document.createElement('span');consentText.textContent='Allow this answer to be shared with the configured external AI provider';label.append(consent,consentText);form.append(label);
 const save=document.createElement('button');save.type='submit';save.className='research-user-action';save.textContent='Save answer';form.append(save);
 const skip=document.createElement('button');skip.type='button';skip.className='research-user-action';skip.textContent='Not available';skip.addEventListener('click',()=>submitResearchObservation(item.id,'unavailable',false));form.append(skip);
 form.addEventListener('submit',e=>{e.preventDefault();submitResearchObservation(item.id,field.value,consent.checked);});
 root.append(form);
 }
}
let researchScriptReviewKey='';
async function submitScriptReview(id,decision){
 if(researchBusy)return;
 if(decision==='share'&&!window.confirm('Share the exact displayed output with the configured external AI provider? Check that it does not contain private data. Previously transmitted information cannot be recalled.'))return;
 researchBusy=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({script_id:id,script_review:decision})});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Could not save review');
 researchScriptReviewKey='';
 }catch(e){window.alert(e.message);}
 finally{researchBusy=false;await refreshResearch();}
}
function renderResearchScriptReviews(items){
 const list=Array.isArray(items)?items:[];
 const key=JSON.stringify(list);if(key===researchScriptReviewKey)return;researchScriptReviewKey=key;
 const root=$('research-script-reviews');
 const opened=new Set(Array.from(root.querySelectorAll('details[open]')).map(x=>x.dataset.script));
 root.replaceChildren();
 if(!list.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No completed script results to review.';root.append(p);return;}
 for(const item of list){
 const card=document.createElement('details');card.className='panel';card.dataset.script=String(item.id);card.style.padding='16px';card.style.margin='10px 0';card.open=opened.has(card.dataset.script);
 const title=document.createElement('summary');title.textContent=item.signal+' · Analysis '+item.id;card.append(title);
 const note=document.createElement('p');note.className='metric-note';note.textContent=item.share_state==='share'?'Approved for external sharing':item.share_state==='private'?'Private; future external sharing disabled':'Awaiting review; private by default';card.append(note);
 const output=document.createElement('pre');output.style.whiteSpace='pre-wrap';output.style.overflowWrap='anywhere';output.style.maxHeight='280px';output.style.overflow='auto';output.textContent=item.output;card.append(output);
 const warning=document.createElement('p');warning.className='metric-note';warning.textContent='Review the complete output. It is untrusted analytical evidence and may contain private vehicle data. Sharing is optional and does not validate a discovery.';card.append(warning);
 for(const pair of [['share','Approve sharing'],['private','Keep private']]){
 const b=document.createElement('button');b.type='button';b.textContent=pair[1];b.disabled=item.share_state===pair[0];b.addEventListener('click',()=>submitScriptReview(item.id,pair[0]));card.append(b);
 }
 root.append(card);
 }
}
let researchValidationKey='';
async function submitResearchValidation(payload){
 if(researchBusy)return;
 researchBusy=true;
 try{
 const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify(payload)});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Validation request failed');
 researchValidationKey='';
 }catch(e){window.alert(e.message);}
 finally{researchBusy=false;await refreshResearch();}
}
function renderResearchValidation(candidates,registered,enabled){
 const list=Array.isArray(candidates)?candidates:[];
 const discoveries=Array.isArray(registered)?registered:[];
 const key=JSON.stringify([list,discoveries,enabled]);if(key===researchValidationKey)return;researchValidationKey=key;
 const root=$('research-validation');root.replaceChildren();
 if(!list.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No candidates ready for independent reference measurements.';root.append(p);}
 for(const item of list){
 const v=item.validation;const h=item.definition;
 const form=document.createElement('form');form.className='panel';form.style.padding='16px';form.style.margin='10px 0';
 const title=document.createElement('strong');title.textContent=item.name+' · hypothesis '+v.hypothesis_id;form.append(title);
 const detail=document.createElement('p');detail.className='metric-note';detail.textContent=h.interface+' · 0x'+Number(h.can_id).toString(16).toUpperCase()+' · '+h.byte_order+' · '+h.bit_length+' bits from '+h.start_bit;form.append(detail);
 const progress=document.createElement('p');progress.textContent=v.measurements+' measurements (minimum 3) · '+v.captures+' captures (minimum 2) · '+Number(v.reference_span).toFixed(2)+' V variation (minimum 0.50 V) · '+v.passed+'/'+v.measurements+' passed';form.append(progress);
 const note=document.createElement('p');note.className='metric-note';note.textContent=v.note;form.append(note);
 if(!item.registered){
 const instruction=document.createElement('p');instruction.textContent='Only while safely parked, with a stable independent voltage measurement and active CAN recording, enter the current measurement in volts. Do not use the CAN candidate itself as the reference.';form.append(instruction);
 const field=document.createElement('input');field.type='number';field.min='9';field.max='16';field.step='0.01';field.required=true;field.placeholder='Independent voltage (V)';field.disabled=!enabled;field.setAttribute('aria-label','Independent voltage in volts');form.append(field);
 const save=document.createElement('button');save.type='submit';save.className='research-user-action';save.textContent='Record reference measurement';save.disabled=!enabled;form.append(save);
 form.addEventListener('submit',e=>{e.preventDefault();submitResearchValidation({validation_hypothesis_id:v.hypothesis_id,validation_voltage:Number(field.value)});});
 const register=document.createElement('button');register.type='button';register.className='research-user-action';register.textContent='Register validated discovery';register.disabled=!enabled||!v.eligible;register.addEventListener('click',()=>submitResearchValidation({register_hypothesis_id:v.hypothesis_id}));form.append(register);
 }else{const p=document.createElement('p');p.textContent='Registered';form.append(p);}
 root.append(form);
 }
 const dest=$('research-registered');dest.replaceChildren();
 for(const item of discoveries){const p=document.createElement('p');p.textContent=item.name+' · independently validated · '+item.id;dest.append(p);}
 if(!discoveries.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No registered discoveries yet.';dest.append(p);}
}
let researchStarting=false;
let researchLastRefresh=0;
let researchInboxBusy=false,researchInboxLast=0;
async function researchNoticeRequest(payload){
 const response=await fetch('/api/research/notifications',payload===undefined?{cache:'no-store'}:{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify(payload)});
 const data=await response.json();if(!response.ok)throw Error(data.error||'Inbox unavailable');return data;
}
function hideResearchNotice(){ $('research-notice-popup').hidden=true; }
$('research-notice-later').addEventListener('click',hideResearchNotice);
$('research-notice-view').addEventListener('click',()=>{hideResearchNotice();selectResearchTab('inbox');$('research-observations').scrollIntoView({behavior:'smooth',block:'start'});});
$('research-stationary-review').addEventListener('change',()=>{if(!$('research-stationary-review').checked)hideResearchNotice();researchInboxLast=0;refreshResearchInbox();});
let researchNoticeDirty=false,researchNoticeSaving=false;
function updateResearchNoticeInterval(){
 const custom=$('research-notice-interval').value==='custom';
 $('research-notice-custom-interval').hidden=!custom;
 $('research-notice-custom-interval').disabled=!custom||researchNoticeSaving||$('research-notice-interval').disabled;
}
for(const id of ['research-notice-limit','research-notice-interval','research-notice-custom-interval']){
 $(id).addEventListener('input',()=>{researchNoticeDirty=true;updateResearchNoticeInterval();$('research-notice-save').disabled=researchNoticeSaving;setText('research-notice-note','Unsaved notification preferences.');});
}
$('research-notice-save').addEventListener('click',async()=>{
 if(researchNoticeSaving)return;
 const limit=Number($('research-notice-limit').value);
 const interval=Number($('research-notice-interval').value==='custom'?$('research-notice-custom-interval').value:$('research-notice-interval').value);
 if($('research-notice-limit').value.trim()===''||!Number.isInteger(limit)||limit<0||limit>100||!Number.isInteger(interval)||interval<1||interval>1440){setText('research-notice-note','Enter a daily limit of 0 to 100 and an interval of 1 to 1440 minutes.');return;}
 researchNoticeSaving=true;$('research-notice-save').disabled=true;
 try{await researchNoticeRequest({limit:limit,interval_minutes:interval});if(limit===0)hideResearchNotice();researchNoticeDirty=false;setText('research-notice-note','Preferences saved.');}
 catch(e){setText('research-notice-note',e.message);}
 finally{researchNoticeSaving=false;$('research-notice-save').disabled=!researchNoticeDirty;researchInboxLast=0;refreshResearchInbox();}
});
async function refreshResearchInbox(){
 if(researchInboxBusy||($('research').hidden&&preferencesActive!=='notifications')||Date.now()-researchInboxLast<15000)return;
 researchInboxBusy=true;researchInboxLast=Date.now();
 try{
 const data=await researchNoticeRequest();
 const items=Array.isArray(data.items)?data.items:[];
 // The global task badge includes all actionable categories, not just questions.
 const select=$('research-notice-limit'),interval=$('research-notice-interval');
 select.disabled=researchNoticeSaving;interval.disabled=researchNoticeSaving;
 if(!researchNoticeDirty&&!researchNoticeSaving){
 select.value=String(data.limit);
 const value=String(data.interval_minutes||240);
 interval.value=Array.from(interval.options).some(o=>o.value===value)?value:'custom';
 $('research-notice-custom-interval').value=value;
 }
 updateResearchNoticeInterval();$('research-notice-save').disabled=!researchNoticeDirty||researchNoticeSaving;
 // The actual answer forms are the inbox. Do not repeat each question.
 if(!researchNoticeSaving&&data.limit>0&&items.some(i=>!i.shown)&&$('research-stationary-review').checked&&!document.hidden&&$('research-notice-popup').hidden){
 const claim=await researchNoticeRequest({claim:true});
 if(claim.notice&&!$('research').hidden&&!document.hidden&&$('research-stationary-review').checked){setText('research-notice-question',claim.notice.signal+': '+claim.notice.question);$('research-notice-popup').hidden=false;}
 }
 }catch(e){$('research-notice-limit').disabled=true;$('research-notice-interval').disabled=true;$('research-notice-custom-interval').disabled=true;$('research-notice-save').disabled=true;setText('research-notice-note',e.message);hideResearchNotice();}
 finally{researchInboxBusy=false;}
}
document.addEventListener('visibilitychange',()=>{if(document.hidden){$('research-stationary-review').checked=false;hideResearchNotice();}});
let researchExchangeBusy=false,researchExchangeLast=0,researchExchangeEditable=false;
function researchExchangeLocal(){return location.hostname==='127.0.0.1'||location.hostname==='[::1]';}
async function researchExchangeRequest(query,payload){
 const res=await fetch('/api/research/exchange'+query,payload===undefined?{cache:'no-store'}:{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify(payload)});
 if(!res.ok){let message='Knowledge exchange unavailable';try{message=(await res.json()).error||message;}catch(e){}throw Error(message);}
 return res;
}
async function refreshResearchExchange(s,force=false){
 const local=researchExchangeLocal(),ready=s.ready!==false;
 researchExchangeEditable=local&&ready&&s.enabled===false&&!s.llm_active&&!s.local_llm_active&&!s.script_active;
 $('research-export').disabled=!local||!ready||researchExchangeBusy;
 $('research-import-file').disabled=!researchExchangeEditable||researchExchangeBusy;
 $('research-import').disabled=!researchExchangeEditable||researchExchangeBusy;
 for(const btn of $('research-imported-leads').querySelectorAll('button'))btn.disabled=!researchExchangeEditable||researchExchangeBusy;
 if(!local||!ready||!$('research-exchange-panel').open||researchExchangeBusy||(!force&&Date.now()-researchExchangeLast<30000))return;
 researchExchangeBusy=true;researchExchangeLast=Date.now();
 try{
 const leads=await (await researchExchangeRequest('?leads=1')).json(),root=$('research-imported-leads');root.replaceChildren();
 for(const lead of leads){
 const block=document.createElement('div');block.style.margin='12px 0';
 const title=document.createElement('strong');title.textContent=lead.signal+' · '+(lead.approved?'Approved for AI sharing':'Awaiting review');
 const note=document.createElement('p');note.textContent=lead.note;block.append(title,note);
 if(lead.source_url){const source=document.createElement('p');source.textContent=lead.source_url;source.className='metric-note';block.append(source);}
 for(const [action,label] of [[lead.approved?'revoke':'approve',lead.approved?'Revoke approval':'Approve for AI sharing'],['delete','Delete lead']]){
 const button=document.createElement('button');button.type='button';button.textContent=label;button.disabled=!researchExchangeEditable;
 button.addEventListener('click',async()=>{if(!researchExchangeEditable||researchExchangeBusy)return;if(action==='approve'&&!window.confirm('Allow this unverified technical lead to be shared with the configured AI provider?'))return;
 researchExchangeBusy=true;try{await researchExchangeRequest('?leads=1',{digest:lead.digest,action:action});setText('research-exchange-note','Lead updated.');}
 catch(e){setText('research-exchange-note',e.message);}finally{researchExchangeBusy=false;researchExchangeLast=0;await refreshResearch();}});
 block.append(button);
 }
 root.append(block);
 }
 if(!leads.length){const p=document.createElement('p');p.className='metric-note';p.textContent='No imported leads.';root.append(p);}
 }catch(e){setText('research-exchange-note',e.message);}finally{researchExchangeBusy=false;}
}
$('research-exchange-panel').addEventListener('toggle',()=>{if($('research-exchange-panel').open){researchExchangeLast=0;refreshResearch();}});
$('research-decisions-export').addEventListener('click',async()=>{
 const button=$('research-decisions-export');
 if(button.disabled)return;
 if(!window.confirm('Download all recorded AI decisions, including complete results? Review the file for private vehicle information before sharing.'))return;
 button.disabled=true;setText('research-decisions-note','Preparing full history…');
 try{
  const res=await fetch('/api/research/decision-export',{method:'POST',headers:{'X-Research-Control':'1'},cache:'no-store'});
  if(!res.ok){const err=await res.json();throw Error(err.error||'Export failed');}
  const blob=await res.blob(),expected=Number(res.headers.get('Content-Length'));
  if(!Number.isFinite(expected)||expected!==blob.size)throw Error('Incomplete download; try again.');
  const url=URL.createObjectURL(blob),a=document.createElement('a');
  a.href=url;a.download='can-ai-decisions-'+new Date().toISOString().slice(0,10)+'.jsonl';document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),60000);
  setText('research-decisions-note',(res.headers.get('X-Decision-Count')||'All')+' recorded decisions exported. Review before sharing.');
 }catch(e){setText('research-decisions-note',e.message);}finally{button.disabled=false;}
});
$('research-export').addEventListener('click',async()=>{
 if(researchExchangeBusy)return;researchExchangeBusy=true;
 try{const res=await researchExchangeRequest('');const url=URL.createObjectURL(await res.blob());const a=document.createElement('a');a.href=url;a.download='can-investigation-knowledge.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);setText('research-exchange-note','Export prepared. Review before sharing.');}
 catch(e){setText('research-exchange-note',e.message);}finally{researchExchangeBusy=false;}
});
$('research-import').addEventListener('click',async()=>{
 if(!researchExchangeEditable||researchExchangeBusy)return;
 const file=$('research-import-file').files[0];if(!file||file.size>262144){setText('research-exchange-note','Choose a JSON lead package no larger than 256 KiB.');return;}
 researchExchangeBusy=true;try{const payload=JSON.parse(await file.text());const data=await (await researchExchangeRequest('',payload)).json();setText('research-exchange-note',data.imported+' new leads imported for review.');$('research-import-file').value='';}
 catch(e){setText('research-exchange-note',e.message);}finally{researchExchangeBusy=false;researchExchangeLast=0;await refreshResearch();}
});
async function refreshResearch(){
 if(researchBusy)return;
 try{
 const response=await fetch('/api/research/status',{cache:'no-store'});
 if(!response.ok)throw Error('Research storage unavailable');
 const s=await response.json();
 await readResearchBatteryTask();
 if(researchBusy)return;
 researchStarting=s.state==='starting'&&s.control_ready===true;
 researchLastRefresh=Date.now();
 renderResearchAgent(s);
 renderResearchActivityHistory(s.activity_history,s.python_status);
 renderResearchProviderHealth(s.provider_health,s.server_time,s.provider_cards,s.usage);
 renderResearchUsage(s.usage,s.provider_settings);
 updateResearchProviderForm(s);
 refreshResearchExchange(s);
 renderResearchProviderTest(s.history);
 const provider=s.provider_settings;setText("research-provider-config",provider?provider.provider+" · "+(provider.model||"No model selected")+" · "+(provider.paid_authorised?"Paid usage authorised":"Free only")+(provider.note?" · "+provider.note:""):"Provider settings unavailable");
 renderResearchLimit(s);
 renderResearchExperiments(s.experiments,s.active_run,s.enabled,s.server_time);
 renderResearchObjectives(s.objectives,s.selected_objective,s.enabled,s.ready!==false,s.current_objective);
 renderResearchHistory(s.history);
 renderResearchObservations(s.observations);
 if(s.ready!==false)refreshResearchInbox();
 renderResearchScriptReviews(s.script_reviews);
 renderResearchValidation(s.validation_candidates,s.registered_decoders,s.enabled);
 if(s.ready===false){
 const toggle=$('research-enable');
 toggle.disabled=s.control_ready!==true;
 if(s.control_ready===true)toggle.checked=s.enabled===true;
 const seconds=Math.max(0,Math.ceil(Number(s.startup_seconds)||0));
 const countdown=Math.floor(seconds/60)+':'+String(seconds%60).padStart(2,'0');
 const checking=s.startup_checking===true;
 const reason=s.startup_reason||'Waiting for core readiness';
 setText('research-title',s.state==='starting'?(checking&&seconds>0?(s.enabled?'Automatic discovery ready in ':'Research controls ready in ')+countdown:'Checking startup readiness'):'Research unavailable');
 setText('research-description',s.state==='starting'?(checking?'Checking continuous system stability.':reason)+' '+(s.enabled?'Automatic discovery will begin when safe.':'Automatic discovery remains switched off.'):'Research service unavailable. Try again shortly.');
 setText('research-count',s.control_ready?'Your preference is saved immediately. Startup pauses whenever a readiness check fails.':'');return;
 }
 $('research-enable').checked=s.enabled;$('research-enable').disabled=false;
 setText('research-title',!s.enabled?'Automatic discovery disabled':s.state==='worker_error'?'Research temporarily unavailable':'Gathering information');
 setText('research-description',!s.enabled?'Background research is paused. Existing discoveries and normal CAN capture remain available.':s.state==='worker_error'?'Local analysis encountered an error. The service will retry.':'Investigates specific vehicle signals using technical references and targeted historical evidence. Questions and suggested tests appear here when independent observations are useful.');
 setText('research-count',(s.objectives||[]).length.toLocaleString('en-GB')+' investigation objectives');
 }catch(e){renderResearchLimit({ready:false});renderResearchAgent({ready:false,state:'worker_error'});$('research-enable').disabled=true;setText('research-title','Research unavailable');setText('research-description',e.message);}
}
$('research-enable').addEventListener('change',async function(){
 researchBusy=true;this.disabled=true;
 try{const response=await fetch('/api/research/status',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({enabled:this.checked})});if(!response.ok)throw Error('Could not save setting');}
 catch(e){window.alert(e.message);}
 finally{researchBusy=false;await refreshResearch();}
});
document.querySelector('nav [data-view="research"]').addEventListener('click',refreshResearch);
$('research-ai-indicator').addEventListener('click',()=>{document.querySelector('nav [data-view="research"]').click();selectResearchTab('ai');});
async function refreshGlobalResearch(){
 if(researchBusy||!$('research').hidden||preferencesActive==='ai'||preferencesActive==='notifications')return;
 $('research-stationary-review').checked=false;hideResearchNotice();
 try{const response=await fetch('/api/research/status',{cache:'no-store'});if(!response.ok)throw Error('Unavailable');const s=await response.json();await readResearchBatteryTask();if($('research').hidden&&!researchBusy)renderResearchAgent(s);}catch(e){renderResearchAgent({ready:false,state:'unavailable'});}
}
setInterval(refreshGlobalResearch,5000);
refreshGlobalResearch();
setInterval(()=>{if((!$('research').hidden||preferencesActive==='ai'||preferencesActive==='notifications')&&(researchStarting||Date.now()-researchLastRefresh>=5000))refreshResearch();},1000);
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
let transmissionSafetyBusy=false;
async function refreshTransmissionSafety(){
 if(transmissionSafetyBusy)return;
 const local=location.hostname==='127.0.0.1'||location.hostname==='[::1]';
 const approvals=$('transmission-safety-approvals'),audit=$('transmission-safety-audit');
 if(!local){approvals.replaceChildren();audit.replaceChildren();setText('transmission-safety-note','Use the local SSH tunnel to inspect or revoke approvals.');return;}
 transmissionSafetyBusy=true;$('transmission-safety-refresh').disabled=true;
 try{
 const res=await fetch('/api/transmission/safety',{cache:'no-store'});const data=await res.json();if(!res.ok)throw Error(data.error||'Safety register unavailable');
 approvals.replaceChildren();audit.replaceChildren();
 setText('transmission-safety-note','Active AI-led transmission disabled. Recorded permissions do not override live safety checks.');
 function line(parent,value){const p=document.createElement('p');p.className='metric-note';p.textContent=value;parent.append(p);}
 for(const record of (data.approvals||[])){
 const item=document.createElement('div');item.className='panel';item.style.padding='12px';item.style.margin='8px 0';
 const scope=record.scope||{};const title=document.createElement('strong');title.textContent=String(record.state).toUpperCase()+' · '+scope.interface;item.append(title);
 line(item,'ECU: '+scope.ecu_identity+' · Firmware: '+scope.firmware_identity);
 line(item,'Vehicle: '+scope.vehicle_identity+' · Bitrate: '+scope.bitrate);
 line(item,'Request: '+scope.payload+' · Destination: '+scope.destination+' · Expected response address: '+scope.response);
 line(item,'Session: '+scope.session+' · Conditions: '+scope.conditions);
 line(item,'Evidence: '+record.evidence_reference+' · Approved: '+(record.approved_at||'Never')+' · Revoked: '+(record.revoked_at||'No'));
 if(record.state==='approved'){
 const button=document.createElement('button');button.type='button';button.textContent='Revoke permission';
 button.onclick=async()=>{if(transmissionSafetyBusy||!window.confirm('Revoke this recorded transmission permission?'))return;transmissionSafetyBusy=true;button.disabled=true;
 try{const res=await fetch('/api/transmission/safety',{method:'POST',headers:{'Content-Type':'application/json','X-Research-Control':'1'},body:JSON.stringify({action:'revoke',digest:record.digest})});const data=await res.json();if(!res.ok)throw Error(data.error||'Revocation failed');}
 catch(e){setText('transmission-safety-note',e.message);button.disabled=false;transmissionSafetyBusy=false;return;}
 transmissionSafetyBusy=false;await refreshTransmissionSafety();};item.append(button);}
 approvals.append(item);
 }
 if(!approvals.children.length)line(approvals,'No recorded transmission approvals.');
 for(const event of (data.audit||[]))line(audit,event.at+' · '+event.action+' · '+event.reason);
 if(!audit.children.length)line(audit,'No audit events recorded.');
 }catch(e){approvals.replaceChildren();audit.replaceChildren();setText('transmission-safety-note',e.message);}
 finally{transmissionSafetyBusy=false;$('transmission-safety-refresh').disabled=false;}
}
$('transmission-safety-refresh').addEventListener('click',refreshTransmissionSafety);
$('transmission-safety-panel').addEventListener('toggle',()=>{if($('transmission-safety-panel').open)refreshTransmissionSafety();});
async function diagnosticAction(entry,action,show){
  if(diagnosticBusy)return;
  diagnosticBusy=true;
  diagnosticErrors.delete(entry.id);
  renderDiagnosticEntries();
  try{
    const headers={'Content-Type':'application/json','X-Research-Control':'1'};
    const payload={id:entry.id,action,overview:show};
    if(action==='test'){
      if(location.hostname!=='127.0.0.1'&&location.hostname!=='[::1]')throw Error('Use the local administrative SSH tunnel for manual diagnostic tests.');
      const prep=await fetch('/api/discoveries/diagnostic',{method:'POST',headers,body:JSON.stringify({id:entry.id,action:'prepare_test'})});
      const challenge=await prep.json();if(!prep.ok)throw Error(challenge.error||'Confirmation unavailable');
      if(!window.confirm(challenge.description+'\n\nConfirm only if you are attending the vehicle, safely parked with parking brake applied, engine off and ignition on. Do not perform this test while driving.\n\nAuthorise this single test?'))return;
      payload.confirmation=challenge.confirmation;payload.parked=true;
      diagnosticErrors.set(entry.id,'Testing…');renderDiagnosticEntries();
    }
    const res=await fetch('/api/discoveries/diagnostic',{method:'POST',headers,body:JSON.stringify(payload)});
    const result=await res.json();if(!res.ok)throw Error(result.error||'Request failed');
    diagnosticErrors.delete(entry.id);
  }catch(e){diagnosticErrors.set(entry.id,e.message);}
  finally{diagnosticBusy=false;await loadDiagnosticEntries();renderDiagnosticEntries();}
}
$('diagnostic-lab').addEventListener('toggle',()=>{if($('diagnostic-lab').open&&!diagnosticBusy)loadDiagnosticEntries();});
loadDiagnosticEntries();
let liveSignalState=null,liveSignalBusy=false,liveSignalSaving=false;
function liveSignalNode(tag,cls,value){const el=document.createElement(tag);if(cls)el.className=cls;if(value!==undefined)el.textContent=value;return el;}
function gearGateWidget(signal){
 const ns='http://www.w3.org/2000/svg';
 const make=(name,attrs)=>{const el=document.createElementNS(ns,name);for(const [k,v] of Object.entries(attrs))el.setAttribute(k,String(v));return el;};
 const active=signal.state==='live'&&signal.value!==null?(signal.value===-1?'R':String(signal.value)):'';
 const svg=make('svg',{viewBox:'0 0 200 160',role:'img','aria-label':active?'Current gear '+active:'Current gear unknown'});
 svg.style.cssText='display:block;width:100%;max-width:200px;height:auto;margin:6px auto;color:inherit';
 svg.append(make('path',{d:'M25 48 V80 H175 M75 48 V112 M125 48 V112 M175 48 V112',fill:'none',stroke:'currentColor','stroke-opacity':'.55','stroke-width':7,'stroke-linecap':'square','stroke-linejoin':'miter'}));
 for(const [label,x,y] of [['R',25,30],['1',75,30],['3',125,30],['5',175,30],['2',75,148],['4',125,148],['6',175,148]]){
  const selected=label===active;
  if(selected)svg.append(make('rect',{x:x-19,y:y-26,width:38,height:34,rx:7,fill:'#2675bc'}));
  const text=make('text',{x,y,'text-anchor':'middle','font-size':28,'font-weight':800,fill:selected?'#ffffff':'currentColor',opacity:selected?1:.62});
  text.textContent=label;svg.append(text);
 }
 return svg;
}
function renderLiveSignals(){
 const state=liveSignalState;if(!state)return;
 const widgets=$('live-signal-widgets'),options=$('live-signal-options'),discoveries=$('live-signal-discoveries');
 widgets.replaceChildren();discoveries.replaceChildren();
 const byId=new Map(state.signals.map(s=>[s.id,s]));
 for(const id of state.selected){const s=byId.get(id);if(!s)continue;
  const cell=liveSignalNode('div','telemetry-tile');
  cell.append(liveSignalNode('div','metric-label',s.name));
  if(s.id==='starter_battery_soc'){
   const value=s.value===null?null:Number(s.value),battery=liveSignalNode('div');battery.style.cssText='position:relative;border:2px solid currentColor;border-radius:6px;height:42px;max-width:160px;margin:8px 9px 8px 0;overflow:hidden';
   if(value!==null){const fill=liveSignalNode('div');fill.style.cssText='position:absolute;inset:3px auto 3px 3px;width:calc('+Math.max(0,Math.min(100,value))+'% - 6px);max-width:calc(100% - 6px);background:'+(value>=80?'#2785bc':value>=50?'#d6a044':'#c45151')+';border-radius:3px;opacity:.65';battery.append(fill);}
   const label=liveSignalNode('div','',value===null?'—':value.toFixed(0)+'%');label.style.cssText='position:relative;text-align:center;line-height:38px;font-weight:700;font-size:24px';battery.append(label);cell.append(battery);
   const volts=byId.get('starter_battery_voltage_1');cell.append(liveSignalNode('div','metric-note',volts&&volts.value!==null?Number(volts.value).toFixed(2)+' V':'Voltage unavailable'));
   cell.append(liveSignalNode('div','metric-note',s.updated_at?'Last read '+new Date(s.updated_at).toLocaleTimeString('en-GB')+' · '+s.state:s.state));
   const refresh=liveSignalNode('button','','Refresh battery');refresh.type='button';refresh.disabled=s.state==='reading';refresh.onclick=async()=>{refresh.disabled=true;try{const response=await fetch('/api/battery/refresh',{method:'POST'});if(!response.ok){const result=await response.json();setText('live-signal-status',result.error||'Battery refresh unavailable');}else{await refreshLiveSignals();}}catch(e){setText('live-signal-status','Battery refresh unavailable');}finally{refresh.disabled=false;}};cell.append(refresh);
  }else if(s.id==='current_gear'){
   cell.append(gearGateWidget(s),liveSignalNode('div','metric-note',s.state==='live'?'Inferred gear · '+s.source:'Gear unknown / stationary'));
  }else{
   cell.append(liveSignalNode('div','diagnostic-overview-value',s.value===null?'—':Number(s.value).toFixed(s.precision)+' '+s.unit),liveSignalNode('div','metric-note',s.state==='live'?'Live · '+s.source:s.state));
  }
  widgets.append(cell);
 }
 if(!widgets.children.length)widgets.append(liveSignalNode('div','metric-note','Choose which live discoveries to show.'));
 for(const s of state.signals){
  const row=liveSignalNode('div','status-row signal-list-row');const info=liveSignalNode('div','signal-list-info');
  info.append(liveSignalNode('strong','signal-list-title',s.name),liveSignalNode('div','signal-list-description',s.confidence),liveSignalNode('div','signal-list-source',s.sources.map(x=>x.interface+' 0x'+x.can_id.toString(16).toUpperCase()).join(' / ')));
  const label=liveSignalNode('label','overview-choice');const check=document.createElement('input');check.type='checkbox';check.checked=state.selected.includes(s.id);check.disabled=liveSignalSaving;check.setAttribute('aria-label','Show '+s.name+' on Overview');
  check.onchange=()=>saveLiveSignalSelection(check.checked?[...state.selected,s.id]:state.selected.filter(x=>x!==s.id));label.append(check,liveSignalNode('span','overview-choice-text',check.checked?'Shown':'Show'));row.append(info,label);discoveries.append(row);
 }
 if(options.hidden)return;
 options.replaceChildren();
 const order=[...state.selected,...state.signals.map(s=>s.id).filter(id=>!state.selected.includes(id))];
 for(const id of order){const s=byId.get(id);if(!s)continue;
  const row=liveSignalNode('div','status-row signal-option-row'),label=liveSignalNode('label','signal-option-choice'),check=document.createElement('input');
  check.type='checkbox';check.checked=state.selected.includes(id);check.disabled=liveSignalSaving;
  check.onchange=()=>saveLiveSignalSelection(check.checked?[...state.selected,id]:state.selected.filter(x=>x!==id));label.append(check,document.createTextNode(' '+s.name));row.append(label);
  if(check.checked){const controls=liveSignalNode('div');for(const delta of [-1,1]){const b=liveSignalNode('button','',delta<0?'↑':'↓');b.type='button';b.setAttribute('aria-label',delta<0?'Move '+s.name+' up':'Move '+s.name+' down');const i=state.selected.indexOf(id),j=i+delta;b.disabled=liveSignalSaving||j<0||j>=state.selected.length;b.onclick=()=>{const next=[...state.selected];[next[i],next[j]]=[next[j],next[i]];saveLiveSignalSelection(next);};controls.append(b);}row.append(controls);}
  options.append(row);
 }
}
async function refreshLiveSignals(){
 if(liveSignalBusy||liveSignalSaving)return;liveSignalBusy=true;
 try{const res=await fetch('/api/signals/overview',{cache:'no-store'});if(!res.ok)throw Error('HTTP '+res.status);const state=await res.json();if(!liveSignalSaving){liveSignalState=state;renderLiveSignals();setText('live-signal-status','');}}
 catch(e){if(liveSignalState){liveSignalState.signals=liveSignalState.signals.map(s=>({...s,value:null,state:'unavailable'}));renderLiveSignals();}setText('live-signal-status','Live signals unavailable');}
 finally{liveSignalBusy=false;}
}
async function saveLiveSignalSelection(selected){
 if(liveSignalSaving)return;liveSignalSaving=true;renderLiveSignals();
 try{const res=await fetch('/api/signals/overview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({selected})});if(!res.ok)throw Error('HTTP '+res.status);liveSignalState=await res.json();setText('live-signal-status','Saved');}
 catch(e){setText('live-signal-status','Could not save selection');}
 finally{liveSignalSaving=false;renderLiveSignals();}
}
$('live-signal-customise').onclick=()=>{const el=$('live-signal-options');el.hidden=!el.hidden;renderLiveSignals();};
refreshLiveSignals();setInterval(refreshLiveSignals,2000);
let fuelSession=null,fuelBusy=false,fuelReceiptID=null;
function ukFuelDate(value){return new Date(value).toLocaleString('en-GB',{timeZone:'Europe/London'});}
function ukFuelInput(value){
 const parts=new Intl.DateTimeFormat('en-GB',{timeZone:'Europe/London',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(new Date(value));
 const p=Object.fromEntries(parts.map(x=>[x.type,x.value]));return p.year+'-'+p.month+'-'+p.day+'T'+p.hour+':'+p.minute;
}
function fuelReceiptISO(value){
 // Interpret the receipt's wall clock in Europe/London, independent of client timezone.
 const target=Date.parse(value+'Z');if(!Number.isFinite(target))throw Error('Enter a receipt date and time');
 for(const offset of [0,3600000]){const candidate=new Date(target-offset);if(ukFuelInput(candidate)===value)return candidate.toISOString();}
 throw Error('Invalid UK receipt time');
}
function renderFuelCalibration(data){
 const list=data.sessions||[];fuelSession=list.find(s=>s.state==='monitoring'||s.state==='receipt_pending')||null;
 const s=fuelSession,pending=s&&s.state==='receipt_pending';
 researchFuelTaskStatus={pending:!!pending,needsStart:!s&&!list.some(x=>x.state==='complete')};
 setText('fuel-task-label',pending?'Receipt needed':s?'Monitoring':researchFuelTaskStatus.needsStart?'Ready to start':'Repeat when refuelling');
 if(pending)$('fuel-calibration-panel').open=true;
 if(lastResearchBadgeStatus)renderResearchTaskBadge(lastResearchBadgeStatus);
 $('fuel-calibration-start').hidden=!!s;$('fuel-calibration-cancel').hidden=!s;
 $('fuel-calibration-receipt').hidden=!pending;
 $('fuel-calibration-overview').hidden=!s;
 const message=!s?'No active session.':pending?'Possible refuelling detected. Receipt details required.':s.baseline===null?'Monitoring: waiting for a stable baseline.':s.candidate!==null?'Monitoring: checking whether the rise persists.':'Monitoring: baseline '+s.baseline+' raw; waiting for refuelling.';
 setText('fuel-calibration-state',message);setText('fuel-calibration-summary',message);
 if(pending){
  setText('fuel-calibration-detected',ukFuelDate(s.candidate_at)+' · '+s.baseline+' → '+s.candidate+' raw. Confirm that this matches your receipt.');
  if(fuelReceiptID!==s.id){$('fuel-calibration-litres').value='';$('fuel-calibration-date').value=ukFuelInput(s.candidate_at);fuelReceiptID=s.id;}
 }else{fuelReceiptID=null;}
 const history=$('fuel-calibration-history');history.replaceChildren();
 for(const item of list.filter(x=>x.state==='complete')){
  const row=liveSignalNode('div','status-row');const delta=item.candidate-item.baseline;
  row.append(liveSignalNode('span','',ukFuelDate(item.receipt_at)+' · '+item.litres.toFixed(2)+' L'),liveSignalNode('span','metric-note',item.baseline+' → '+item.candidate+' raw · '+(item.litres/delta).toFixed(4)+' L/raw'));history.append(row);
 }
}
async function refreshFuelCalibration(){
 if(fuelBusy)return;fuelBusy=true;
 try{const res=await fetch('/api/fuel/calibration',{cache:'no-store'});if(!res.ok)throw Error('Could not load calibration');renderFuelCalibration(await res.json());}
 catch(e){setText('fuel-calibration-error',e.message);}
 finally{fuelBusy=false;}
}
async function fuelCalibrationAction(action){
 if(fuelBusy)return;fuelBusy=true;setText('fuel-calibration-error','');
 try{
  const body={action,id:fuelSession?fuelSession.id:0};
  if(action==='complete'){body.litres=Number($('fuel-calibration-litres').value);body.receipt_at=fuelReceiptISO($('fuel-calibration-date').value);}
  const res=await fetch('/api/fuel/calibration',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data=await res.json();if(!res.ok)throw Error(data.error||'Could not save calibration');renderFuelCalibration(data);
 }catch(e){setText('fuel-calibration-error',e.message);}
 finally{fuelBusy=false;}
}
$('fuel-calibration-start').onclick=()=>fuelCalibrationAction('start');
$('fuel-calibration-cancel').onclick=()=>fuelCalibrationAction('cancel');
$('fuel-calibration-complete').onclick=()=>fuelCalibrationAction('complete');
$('fuel-calibration-resume').onclick=()=>fuelCalibrationAction('resume');
function openFuelTask(){document.querySelector('nav [data-view="research"]').click();selectResearchTab('inbox');$('fuel-calibration-panel').open=true;$('fuel-calibration-panel').scrollIntoView({block:'start'});}
$('fuel-calibration-open').onclick=openFuelTask;
$('fuel-calibration-task-link').onclick=openFuelTask;
refreshFuelCalibration();setInterval(refreshFuelCalibration,5000);

async function refreshPlaces(){
 const root=$('places-list');
 try{const res=await fetch('/api/interesting-places',{cache:'no-store'});if(!res.ok)throw Error('HTTP '+res.status);const data=await res.json();root.replaceChildren();
 if(!data.places.length){root.append(liveSignalNode('p','metric-note','No saved places yet. Press B2 when it is not needed by the mileage logger.'));return;}
 for(const p of data.places){const row=liveSignalNode('div','status-row');row.style.padding='12px';const info=liveSignalNode('div');const coords=p.latitude.toFixed(6)+', '+p.longitude.toFixed(6);info.append(liveSignalNode('strong','','Place '+p.id),liveSignalNode('div','metric-note',new Date(p.saved_at).toLocaleString('en-GB')),liveSignalNode('div','',coords));const link=liveSignalNode('a','','Open map');link.href='https://www.google.com/maps/search/?api=1&query='+encodeURIComponent(coords);link.target='_blank';link.rel='noopener noreferrer';row.append(info,link);root.append(row);}
 }catch(e){root.textContent='Saved places unavailable';}
}
$('places-refresh').onclick=refreshPlaces;
document.querySelector('nav [data-view="interesting-places"]')?.addEventListener('click',refreshPlaces);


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
    updateTraffic(s);

    if($('manual-vcan-panel'))$('manual-vcan-panel').hidden=s.network_type!=='virtual';
    if($('manual-hscan-panel'))$('manual-hscan-panel').hidden=s.network_type==='virtual';
    if($('manual-mscan-panel'))$('manual-mscan-panel').hidden=s.network_type==='virtual';
    setText('selected-mode',s.network_type==='virtual'?'Virtual CAN':s.network_type==='physical'?'Physical CAN':'Unavailable');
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
    resetTraffic();
    $('overview-mode-dot').className='dot bad';
    setText('clock', 'Offline');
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
const parkingCurves=[null,null,null,null];
let calSensor=3,calStable=false,parkingReal=null,parkingHome=false;
// Common distance thresholds, nearest to furthest. Outer sensors have no final two arcs.
const parkingThresholds=[40,60,80,100,120,140,160,180];
function parkingEstimate(v,knots){
 if(!Number.isInteger(v)||v<=0||v>31)return {cm:null,label:'—'};
 if(!knots||!knots.length){
  const cm=180-(v-1)*155/30;
  return {cm,label:v===31?'~25 cm (sat.)':'~'+Math.round(cm/5)*5+' cm (est.)'};
 }
 if(v===31)return {cm:null,label:'Saturated'};
 if(v<knots[0].raw||v>knots[knots.length-1].raw)return {cm:null,label:'Out of range'};
 for(let i=0;i<knots.length;i++){
  const b=knots[i];if(v===b.raw)return {cm:b.cm,label:'~'+Math.round(b.cm)+' cm'};
  if(v<b.raw&&i>0){const a=knots[i-1],cm=a.cm+(b.cm-a.cm)*(v-a.raw)/(b.raw-a.raw);return {cm,label:'~'+Math.round(cm)+' cm'};}
 }
 return {cm:null,label:'—'};
}
function parkingColour(cm){return cm<=40?'#ff795b':cm<=80?'#ffc16b':'#63c7e5';}
function parkingArcActive(cm,k){return cm!==null && cm<=parkingThresholds[k];}
function parkingDistance(v,sensor){return parkingEstimate(v,parkingCurves[sensor]).label;}
// Reuse the exact overview artwork and arc paths; the cropped viewBox hides the rest of the van.
let calGraphicSensor=-1;
function renderCalGraphic(v,estimate){
 const root=$('cal-parking-graphic');
 const front=calSensor>=4;
 const index=calSensor%4;
 const name=(front?'Front ':'Rear ')+['outer left','inner left','inner right','outer right'][index];
 if(calGraphicSensor!==calSensor){
  const original=$('parking-overview-graphic');
  const nodes=[];
  root.setAttribute('viewBox',front?'0 0 320 178':'0 412 320 178');
  for(let k=0;k<((index===0||index===3)?6:8);k++){
   const path=$((front?'front-bar-':'park-bar-')+index+'-'+k).cloneNode(true);
   path.removeAttribute('id');
   path.setAttribute('data-cal-arc',k);
   nodes.push(path);
  }
  const vehicle=original.querySelector('image').cloneNode(true);
  vehicle.removeAttribute('id');
  nodes.push(vehicle);
  root.replaceChildren(...nodes);
  root.setAttribute('aria-label',name+' parking sensor, top-down view');
  setText('cal-sensor-caption',name);
  calGraphicSensor=calSensor;
 }
 for(const path of root.querySelectorAll('[data-cal-arc]')){
  const k=Number(path.getAttribute('data-cal-arc'));
  const known=parkingArcActive(estimate.cm,k);
  const saturated=v===31&&estimate.cm===null;
  path.setAttribute('stroke',known?parkingColour(estimate.cm):saturated?'#ff795b':'#8692a0');
  // Keep the selected sector visibly identifiable even with no live detection.
  path.setAttribute('stroke-opacity',known||saturated?'1':'.30');
 }
}
function renderCalLive(v){
 const front=calSensor>=4;
 if(front)v=null;
 calLive=v;
 setText('cal-network-label',front?'Front sensors · CAN discovery pending':'Rear sensors · HS-CAN 0x22A');
 setText('cal-instructions',front?'Preview only. Front CAN signals have not been identified; calibration is not yet available.':'Park securely, engine off, ignition on and reverse selected. Place an object in front of the selected rear sensor, hold it still until stable, then snapshot the reading.');
 $('cal-save').disabled=front||calBusy;
 setText('cal-live-state',front?'Awaiting CAN discovery':v===null?'Unavailable':v===0?'No detection':'Raw '+v+'/31 · '+(calStable?'Stable':'Hold still'));
 setText('cal-live-value',parkingDistance(v,calSensor));
 $('cal-fill').style.width=(v===null?0:v/31*100)+'%';
 const estimate=parkingEstimate(v,parkingCurves[calSensor]);
 renderCalGraphic(v,estimate);
 $('cal-fill').style.background=estimate.cm===null?'#8692a0':parkingColour(estimate.cm);
 if(v===null)$('cal-meter').removeAttribute('aria-valuenow');else $('cal-meter').setAttribute('aria-valuenow',v);
 $('cal-snapshot').disabled=front||calBusy||!calStable||!(v>0)||parkingHome;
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
 if(!calData.samples.length)root.textContent=calSensor>=4?'Front sensor measurements unavailable until CAN discovery':'No snapshots yet';
 setText('cal-saved',calSensor>=4?'Awaiting front CAN discovery':calData.saved_at?'Saved '+new Date(calData.saved_at).toLocaleString('en-GB')+' · '+calData.knots.length+' measured codes':'No saved calibration');
 const g=$('cal-plot-data');g.replaceChildren();
 const pts=calData.knots;const max=Math.max(180,...pts.map(p=>p.cm),...calData.samples.filter(p=>p.cm!==null).map(p=>p.cm));
 const x=v=>35+(v-1)*275/30,y=v=>150-v/max*135;
 function shape(tag,attrs){const el=document.createElementNS('http://www.w3.org/2000/svg',tag);for(const [k,v] of Object.entries(attrs))el.setAttribute(k,v);g.append(el);}
 if(pts.length)shape('polyline',{points:pts.map(p=>x(p.raw)+','+y(p.cm)).join(' '),fill:'none',stroke:'#63c7e5','stroke-width':2});
 for(const p of calData.samples)if(p.cm!==null)shape('circle',{cx:x(p.raw),cy:y(p.cm),r:3,fill:'#ffc16b'});
 const label=document.createElementNS('http://www.w3.org/2000/svg','text');label.setAttribute('x','3');label.setAttribute('y','25');label.setAttribute('font-size','10');label.setAttribute('fill','currentColor');label.textContent=Math.round(max);g.append(label);
 setText('parking-distance-method',parkingCurves.filter(k=>k&&k.length).length+'/4 rear sensors calibrated · remaining estimates provisional · front unavailable');
 renderCalLive(calLive);
}
async function calAction(body){
 if(calBusy||calSensor>=4)return;
 calBusy=true;$('cal-sensor').disabled=true;renderCalLive(calLive);
 try{
  const response=await fetch('/api/parking/calibration?sensor='+calSensor,{cache:'no-store',...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})});
  const data=await response.json();if(!response.ok)throw Error(data.error||'Request failed');
  calData=data;parkingCurves[calSensor]=data.knots;renderCalData();setText('cal-feedback',body?({snapshot:'Snapshot saved. Enter measured distance.',measure:'Measurement recorded.',delete:'Sample removed. Saved curve unchanged until recalculated.',save:'Calibration permanently saved.'}[body.action]||''):'');
 }catch(e){setText('cal-feedback',e.message+' · reload saved samples if connection was interrupted.');}
 finally{calBusy=false;$('cal-sensor').disabled=false;renderCalLive(calLive);}
}
$('cal-snapshot').onclick=()=>calAction({action:'snapshot'});
$('cal-save').onclick=()=>calAction({action:'save'});
document.querySelector('nav [data-view="parking-calibration"]').addEventListener('click',()=>calAction(null));
$('cal-sensor').onchange=()=>{calSensor=Number($('cal-sensor').value);calData={samples:[],knots:[],saved_at:''};calLive=null;calStable=false;setText('cal-feedback',calSensor>=4?'Front sensor preview only.':'');renderCalData();if(calSensor<4)calAction(null);};
async function loadParkingCurves(){
 await Promise.all([0,1,2,3].filter(i=>i!==calSensor).map(async i=>{try{const r=await fetch('/api/parking/calibration?sensor='+i,{cache:'no-store'});if(r.ok){const d=await r.json();parkingCurves[i]=d.knots;}}catch(e){}}));
 setText('parking-distance-method',parkingCurves.filter(k=>k&&k.length).length+'/4 rear sensors calibrated · remaining estimates provisional · front unavailable');
}
calAction(null);loadParkingCurves();
function renderParking(data){
 parkingHome=!!(data&&data.home);
 $('parking-preview').hidden=!parkingHome;
 if(!parkingHome)$('parking-simulate').checked=false;
 const simulated=parkingHome&&$('parking-simulate').checked;
 $('parking-preview-controls').hidden=!simulated;
 const reading=simulated?{active:true,raw:[0,1,2,3].map(i=>Number($('park-sim-'+i).value))}:data&&data.ready&&data.reading;
 const active=reading&&reading.active;
 calStable=!!(calSensor<4&&!simulated&&active&&reading.stable&&reading.stable[calSensor]);
 renderCalLive(calSensor<4&&!simulated&&active?reading.raw[calSensor]:null);
 setText('parking-state',simulated?'SIMULATED · not vehicle data':!reading?'Data unavailable':active?'Reverse signature · provisional':'Inactive / unverified');
 for(let i=0;i<4;i++){
  const v=active?reading.raw[i]:null;
  const estimate=parkingEstimate(v,parkingCurves[i]);
  setText('park-distance-'+i,estimate.label);
  setText('park-raw-'+i,v===null?'Unavailable':v===0?'No reading':'Raw '+v+'/31');
  const maxBars=(i===0||i===3)?6:8;
  for(let k=0;k<maxBars;k++){
   const el=$('park-bar-'+i+'-'+k);
   const known=parkingArcActive(estimate.cm,k);
   const saturated=v===31&&estimate.cm===null;
   el.setAttribute('stroke',known?parkingColour(estimate.cm):saturated?'#ff795b':'#8692a0');
   el.setAttribute('stroke-opacity',known||saturated?'1':'.15');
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

if(typeof location!=='undefined'&&location.search&&typeof URLSearchParams!=='undefined')openAppPreferences();
</script>
</body>
</html>`

func (a *App) currentLiveSignals() []liveSignalReading {
 if a.capture==nil { return (*CaptureManager)(&CaptureManager{}).liveSignalReadings(time.Now()) }
 return append(a.capture.liveSignalReadings(time.Now()),a.battery.readings(time.Now())...)
}
func (a *App) handleLiveSignals(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodGet {w.Header().Set("Allow","GET");writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"GET required"});return}
 w.Header().Set("Cache-Control","no-store")
 writeJSON(w,http.StatusOK,map[string]interface{}{"signals":a.currentLiveSignals()})
}
func (a *App) handleLiveSignalOverview(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 if r.Method!=http.MethodGet && r.Method!=http.MethodPost {w.Header().Set("Allow","GET, POST");writeJSON(w,http.StatusMethodNotAllowed,map[string]string{"error":"GET or POST required"});return}
 fail:=func(){writeJSON(w,http.StatusInternalServerError,map[string]string{"error":"Could not access live signal preferences"})}
 if r.Method==http.MethodPost {
  var req struct{Selected []string `json:"selected"`}
  if err:=json.NewDecoder(http.MaxBytesReader(w,r.Body,16384)).Decode(&req);err!=nil || req.Selected==nil {writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Invalid selection"});return}
  known:=map[string]bool{};for _,def:=range a.currentLiveSignals(){known[def.ID]=true}
  seen:=map[string]bool{};for _,id:=range req.Selected{if !known[id]||seen[id]{writeJSON(w,http.StatusBadRequest,map[string]string{"error":"Unknown or duplicate signal"});return};seen[id]=true}
  tx,err:=a.db.BeginTx(r.Context(),nil);if err!=nil{fail();return}
  defer tx.Rollback()
  if _,err=tx.ExecContext(r.Context(),"DELETE FROM live_signal_overview");err!=nil{fail();return}
  for i,id:=range req.Selected{if _,err=tx.ExecContext(r.Context(),"INSERT INTO live_signal_overview(signal_id,position) VALUES(?,?)",id,i);err!=nil{fail();return}}
  if err=tx.Commit();err!=nil{fail();return}
 }
 rows,err:=a.db.QueryContext(r.Context(),"SELECT signal_id FROM live_signal_overview ORDER BY position");if err!=nil{fail();return}
 selected:=[]string{}
 for rows.Next(){var id string;if err=rows.Scan(&id);err!=nil{rows.Close();fail();return};selected=append(selected,id)}
 err=rows.Err();rows.Close();if err!=nil{fail();return}
 writeJSON(w,http.StatusOK,map[string]interface{}{"signals":a.currentLiveSignals(),"selected":selected})
}

type interestingPlace struct {
 ID int64 `json:"id"`
 SavedAt string `json:"saved_at"`
 Latitude float64 `json:"latitude"`
 Longitude float64 `json:"longitude"`
}
func(a *App) handleInterestingPlaces(w http.ResponseWriter,r *http.Request){
 w.Header().Set("Cache-Control","no-store")
 fail:=func(status int,msg string){writeJSON(w,status,map[string]string{"error":msg})}
 switch r.Method{
 case http.MethodPost:
  // Only the local GPIO logger may create a bookmark. No client coordinates.
  host,_,err:=net.SplitHostPort(r.RemoteAddr)
  ip:=net.ParseIP(host)
  if err!=nil||ip==nil||!ip.IsLoopback(){fail(http.StatusForbidden,"Local button only");return}
  if a.capture==nil{fail(http.StatusServiceUnavailable,"GPS unavailable");return}
  p,ok:=a.capture.freshGPSPosition(time.Now())
  if !ok{fail(http.StatusServiceUnavailable,"No fresh GPS position");return}
  place:=interestingPlace{SavedAt:time.Now().UTC().Format(time.RFC3339Nano),Latitude:p.latitude,Longitude:p.longitude}
  result,err:=a.db.ExecContext(r.Context(),"INSERT INTO interesting_places(saved_at,latitude,longitude) VALUES(?,?,?)",place.SavedAt,place.Latitude,place.Longitude)
  if err!=nil{fail(http.StatusInternalServerError,"Could not save place");return}
  place.ID,_=result.LastInsertId()
  writeJSON(w,http.StatusCreated,place)
 case http.MethodGet:
  rows,err:=a.db.QueryContext(r.Context(),"SELECT id,saved_at,latitude,longitude FROM interesting_places ORDER BY id DESC")
  if err!=nil{fail(http.StatusInternalServerError,"Could not read places");return}
  defer rows.Close()
  places:=[]interestingPlace{}
  for rows.Next(){var p interestingPlace;if err=rows.Scan(&p.ID,&p.SavedAt,&p.Latitude,&p.Longitude);err!=nil{fail(http.StatusInternalServerError,"Could not read places");return};places=append(places,p)}
  if rows.Err()!=nil{fail(http.StatusInternalServerError,"Could not read places");return}
  writeJSON(w,http.StatusOK,map[string]interface{}{"places":places})
 default:
  w.Header().Set("Allow","GET, POST");fail(http.StatusMethodNotAllowed,"GET or POST required")
 }
}
