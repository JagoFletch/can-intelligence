package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const odometerReportPath = "/var/lib/can-intelligence/odometer-tests/latest.json"

type OdometerDiscoveryResult struct {
	TesterPresent string `json:"tester_present,omitempty"`
	Display     string   `json:"display"`
	Status      string   `json:"status"`
	Raw         string   `json:"raw,omitempty"`
	KM          *float64 `json:"km,omitempty"`
	Miles       *float64 `json:"miles,omitempty"`
	NRC         string   `json:"nrc,omitempty"`
	RequestedAt string   `json:"requested_at,omitempty"`
	ReceivedAt  string   `json:"received_at,omitempty"`
}

type OdometerTestEvent struct {
	At         string                  `json:"at"`
	Stage      string                  `json:"stage"`
	Network    string                  `json:"network,omitempty"`
	Interface  string                  `json:"interface,omitempty"`
	Bitrate    int                     `json:"bitrate,omitempty"`
	Message    string                  `json:"message"`
	RequestID  string                  `json:"request_id,omitempty"`
	ResponseID string                  `json:"response_id,omitempty"`
	DID        string                  `json:"did,omitempty"`
	Result     *OdometerDiscoveryResult `json:"result,omitempty"`
}

type OdometerPassiveFrame struct {
	Timestamp       string `json:"timestamp"`
	CANID           string `json:"can_id"`
	Data            string `json:"data"`
	Byte1To3KM      *uint32 `json:"byte_1_to_3_km,omitempty"`
	Byte3To5KM      *uint32 `json:"byte_3_to_5_km,omitempty"`
}

type OdometerNetworkReport struct {
	Network       string                `json:"network"`
	Interface     string                `json:"interface"`
	Bitrate       int                   `json:"bitrate"`
	AdapterSerial string                `json:"adapter_serial"`
	CaptureIDs    []int64               `json:"capture_ids,omitempty"`
	PassiveFrames []OdometerPassiveFrame `json:"passive_candidate_frames,omitempty"`
}

type OdometerDiscoveryReport struct {
	StartedAt  string                             `json:"started_at"`
	FinishedAt string                             `json:"finished_at,omitempty"`
	Status     string                             `json:"status"`
	Vehicle    string                             `json:"vehicle"`
	Networks   []OdometerNetworkReport            `json:"networks"`
	Results    map[string]OdometerDiscoveryResult `json:"results"`
	Events     []OdometerTestEvent                `json:"events"`
	Notes      []string                           `json:"notes"`
}

type OdometerDiscoveryState struct {
	mu      sync.RWMutex
	running bool
	status  string
	report  OdometerDiscoveryReport
	cancel  context.CancelFunc
}

func NewOdometerDiscoveryState() *OdometerDiscoveryState {
	s := &OdometerDiscoveryState{status: "Not run"}
	if data, err := os.ReadFile(odometerReportPath); err == nil {
		if json.Unmarshal(data, &s.report) == nil {
			s.status = s.report.Status
			if s.status == "Testing…" || s.status == "Running" {
				s.report.Status = "Interrupted by application restart"
				s.report.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
				s.report.Events = append(s.report.Events, OdometerTestEvent{
					At: s.report.FinishedAt, Stage: "interrupted",
					Message: "The application restarted before the test completed. Any interface restoration must be verified before another test.",
				})
				s.status = s.report.Status
				_ = s.persistLocked()
			}
		}
	}
	if s.report.Results == nil {
		s.report.Results = emptyOdometerResults()
	}
	return s
}

func emptyOdometerResults() map[string]OdometerDiscoveryResult {
	results := make(map[string]OdometerDiscoveryResult)
	for _, network := range []string{"hs", "ms"} {
		for _, item := range []string{"pcm", "abs", "ipc_dd01", "ipc_404c"} {
			results[network+"_"+item] = OdometerDiscoveryResult{Display: "Not tested", Status: "not_tested"}
		}
	}
	results["hs_ipc_6180"] = OdometerDiscoveryResult{Display: "Not tested", Status: "not_tested"}
	return results
}

func (s *OdometerDiscoveryState) begin() (context.Context, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return nil, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.running = true
	now := time.Now().UTC().Format(time.RFC3339Nano)
	s.status = "Reading PCM odometer…"
	s.report = OdometerDiscoveryReport{
		StartedAt: now, Status: s.status, Vehicle: "2014 Ford Transit Mk8 / V363, 2.2 TDCi",
		Networks: make([]OdometerNetworkReport, 0, 2),
		Results: emptyOdometerResults(),
		Events: []OdometerTestEvent{},
		Notes: []string{
			"Verified OBD wiring and rates: HS-CAN on pins 6/14 at 500 kbit/s; MS-CAN on pins 3/11 at 125 kbit/s.",
			"Diagnostic requests are active CAN transmissions and occur only after the user presses Test odometer.",
			"UDS Tester Present (0x3E 00) precedes the PCM ReadDataByIdentifier (0x22) request. No writes, security access, session changes, programming or routine-control commands are sent.",
			"PCM DD01 is decoded as a 24-bit big-endian value in whole kilometres. Other historical test results are retained but not queried in this run.",
			"This run targets only PCM DD01 on HS-CAN. FORScan USB capture returned 62 DD 01 03 7F 79 (229241 km), consistent with the cluster displaying 142443 miles. Zero TX padding is a transport hypothesis, not verified by the USB capture.",
			"Passive frame 0x430 layouts and 0x3A0 are exploratory candidates only, not confirmed Transit odometer signals; treat 0 and 0xFFFFFF as invalid candidate values.",
			"Only candidate IDs 0x430 and 0x3A0 are copied into this report; all other received raw frames remain in the CAN database under the capture IDs listed per network.",
		},
	}
	if err := s.persistLocked(); err != nil { log.Printf("Could not persist odometer test report: %v", err) }
	return ctx, true
}

func (s *OdometerDiscoveryState) stop() bool {
	s.mu.RLock()
	cancel, running := s.cancel, s.running
	s.mu.RUnlock()
	if !running || cancel == nil {
		return false
	}
	cancel()
	return true
}

func (s *OdometerDiscoveryState) addEvent(event OdometerTestEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if event.At == "" {
		event.At = time.Now().UTC().Format(time.RFC3339Nano)
	}
	s.report.Events = append(s.report.Events, event)
	if err := s.persistLocked(); err != nil { log.Printf("Could not persist odometer test report: %v", err) }
}

func (s *OdometerDiscoveryState) addNetwork(report OdometerNetworkReport) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.report.Networks = append(s.report.Networks, report)
	if err := s.persistLocked(); err != nil { log.Printf("Could not persist odometer test report: %v", err) }
}

func (s *OdometerDiscoveryState) setResult(key string, result OdometerDiscoveryResult, event OdometerTestEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.report.Results[key] = result
	if event.At == "" {
		event.At = time.Now().UTC().Format(time.RFC3339Nano)
	}
	event.Result = &result
	s.report.Events = append(s.report.Events, event)
	if err := s.persistLocked(); err != nil { log.Printf("Could not persist odometer test report: %v", err) }
}

func (s *OdometerDiscoveryState) finish(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	s.cancel = nil
	s.running = false
	s.report.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	switch {
	case err == nil:
		s.status = "Test complete"
	case errors.Is(err, context.Canceled) && err.Error() == context.Canceled.Error():
		s.status = "Stopped"
	default:
		// A cancellation combined with a restoration/restart failure is a
		// fault, not a clean user stop.
		s.status = "Test finished with an error: " + err.Error()
	}
	s.report.Status = s.status
	s.report.Events = append(s.report.Events, OdometerTestEvent{
		At: s.report.FinishedAt, Stage: "finished", Message: s.status,
	})
	if err := s.persistLocked(); err != nil { log.Printf("Could not persist odometer test report: %v", err) }
}

func (s *OdometerDiscoveryState) persistLocked() error {
	if err := os.MkdirAll("/var/lib/can-intelligence/odometer-tests", 0750); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s.report, "", "  ")
	if err != nil {
		return err
	}
	tmp := odometerReportPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0640); err != nil {
		return err
	}
	return os.Rename(tmp, odometerReportPath)
}

func (s *OdometerDiscoveryState) snapshot() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	summary := "ODO · Not tested"
	if s.running {
		summary = "ODO · Reading PCM…"
	} else {
		foundReading := false
		for _, key := range []string{"hs_pcm"} {
			if value := s.report.Results[key]; value.KM != nil {
				summary = fmt.Sprintf("ODO · %.0f km", *value.KM)
				foundReading = true
				break
			}
		}
		switch {
		case s.status == "Stopped":
			summary = "ODO · Stopped"
		case strings.HasPrefix(s.status, "Test finished with an error:"):
			summary = "ODO · Error"
		case strings.Contains(s.status, "Interrupted"):
			summary = "ODO · Interrupted"
		case !foundReading && s.report.StartedAt != "":
			summary = "ODO · Test complete"
		}
	}
	results := make(map[string]OdometerDiscoveryResult, len(s.report.Results))
	for key, value := range s.report.Results {
		results[key] = value
	}
	return map[string]interface{}{"running": s.running, "status": s.status, "summary": summary, "results": results}
}

func (s *OdometerDiscoveryState) hasReport() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.report.StartedAt != ""
}

func (s *OdometerDiscoveryState) reportBytes() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.MarshalIndent(s.report, "", "  ")
}

func (a *App) handleOdometerReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	data, err := a.odometerTest.reportBytes()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Could not create the odometer report"})
		return
	}
	if len(data) == 0 || !a.odometerTest.hasReport() {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "No odometer test report is available yet"})
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", "attachment; filename=\"transit-odometer-test-report.json\"")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (a *App) handleOdometerDiscovery(w http.ResponseWriter, r *http.Request) {
	if a.odometerTest == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Odometer test is unavailable"})
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, a.odometerTest.snapshot())
	case http.MethodPost:
		var request struct { Action string `json:"action"` }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid request"})
			return
		}
		switch request.Action {
		case "start":
            // Exploratory multi-request diagnostics require a dedicated,
            // verified safety gate. The legacy start API cannot grant it.
            if err := a.checkExploratoryOdometerSafety(r.Context()); err != nil {
                writeJSON(w, http.StatusForbidden, map[string]string{"error":err.Error()})
                return
            }
			ctx, ok := a.odometerTest.begin()
			if !ok {
				writeJSON(w, http.StatusConflict, map[string]string{"error": "Odometer test is already running"})
				return
			}
			go a.runOdometerDiscovery(ctx)
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "Started"})
		case "stop":
			if !a.odometerTest.stop() {
				writeJSON(w, http.StatusConflict, map[string]string{"error": "No odometer test is running"})
				return
			}
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "Stopping"})
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Action must be start or stop"})
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET or POST required"})
	}
}

type odometerQuery struct {
	key         string
	ecu         string
	label       string
	requestID   uint32
	responseID  uint32
	did         uint16
	scale       float64
}

var transitOdometerQueries = []odometerQuery{
	{key: "pcm", ecu: "PCM", label: "PCM", requestID: 0x7E0, responseID: 0x7E8, did: 0xDD01, scale: 1},
	{key: "abs", ecu: "ABS", label: "ABS", requestID: 0x760, responseID: 0x768, did: 0xDD01, scale: 1},
	{key: "ipc_6180", ecu: "IPC", label: "IPC Odometer 6180", requestID: 0x720, responseID: 0x728, did: 0x6180, scale: 0.1},
	{key: "ipc_dd01", ecu: "IPC", label: "Cluster DD01", requestID: 0x720, responseID: 0x728, did: 0xDD01, scale: 1},
	{key: "ipc_404c", ecu: "IPC", label: "Cluster 404C", requestID: 0x720, responseID: 0x728, did: 0x404C, scale: 0.1},
}

func (a *App) runOdometerDiscovery(parent context.Context) {
    if err := a.checkExploratoryOdometerSafety(parent); err != nil {
        a.odometerTest.finish(err)
        return
    }
	ctx, cancel := context.WithTimeout(parent, 22*time.Second)
	defer cancel()
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	mode, err := readMileageMode()
	if err != nil || mode != "VAN" {
		if err == nil { err = fmt.Errorf("the odometer test is available only in verified VAN mode") }
		a.odometerTest.addEvent(OdometerTestEvent{Stage:"preflight", Message:err.Error()})
		a.odometerTest.finish(err)
		return
	}

	sources := physicalCaptureSources()
	sources = sources[:0:0]
	for _, source := range physicalCaptureSources() { if source.interfaceName == "can0" { sources = append(sources, source) } }
	if len(sources) != 1 { err = fmt.Errorf("HS-CAN source unavailable") }
	if err != nil {
		a.odometerTest.addEvent(OdometerTestEvent{Stage:"preflight", Message:err.Error()})
		a.odometerTest.finish(err)
		return
	}

	networkCaptureIDs := make(map[string][]int64)
	for _, source := range sources {
		if ctx.Err() != nil { err = ctx.Err(); break }
		if source.interfaceName != "can0" && source.interfaceName != "can1" {
			err = fmt.Errorf("refusing unapproved interface %s", source.interfaceName)
			break
		}
		if source.bitrate == 0 {
			err = fmt.Errorf("%s has no confirmed bitrate", source.networkName)
			break
		}
		if err = verifyOdometerInterface(source); err != nil {
			a.odometerTest.addEvent(OdometerTestEvent{Stage:"preflight", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:err.Error()})
			break
		}
		captureIDs, networkErr := a.runOdometerNetwork(ctx, source)
		networkCaptureIDs[source.interfaceName] = append(networkCaptureIDs[source.interfaceName], captureIDs...)
		if networkErr != nil {
			err = networkErr
			break
		}
	}
	if err == nil && ctx.Err() != nil { err = ctx.Err() }

	for _, source := range sources {
		ids := networkCaptureIDs[source.interfaceName]
		passive, readErr := a.readPassiveOdometerCandidates(ids)
		if readErr != nil {
			a.odometerTest.addEvent(OdometerTestEvent{Stage:"passive_analysis", Network:source.networkName, Interface:source.interfaceName, Message:"Could not retrieve passive candidate frames: "+readErr.Error()})
			continue
		}
		a.odometerTest.addNetwork(OdometerNetworkReport{
			Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate,
			AdapterSerial:source.adapterSerial, CaptureIDs:ids, PassiveFrames:passive,
		})
		a.odometerTest.addEvent(OdometerTestEvent{Stage:"passive_analysis", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:fmt.Sprintf("Recorded %d passive candidate frames across IDs 0x430 and 0x3A0", len(passive))})
	}

	a.odometerTest.finish(err)
}


func (a *App) runOdometerNetwork(ctx context.Context, source captureSource) (captureIDs []int64, retErr error) {
	mode, modeErr := readMileageMode()
	if modeErr != nil || mode != "VAN" { return nil, errOdometerModeChanged }
	status := a.capture.getStatusForInterface(source.interfaceName)
	captureWasRunning := status.Running
	captureIDs = make([]int64, 0, 2)
	if status.CaptureID > 0 { captureIDs = append(captureIDs, status.CaptureID) }
	if captureWasRunning {
		if err := a.capture.stopAndWaitInterface(source.interfaceName); err != nil {
			return captureIDs, fmt.Errorf("could not pause %s passive capture: %w", source.interfaceName, err)
		}
		a.odometerTest.addEvent(OdometerTestEvent{Stage:"capture_paused", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:"Paused the passive candump process before diagnostic transmission"})
	}

	// Once the capture has been paused, always attempt to restore listen-only
	// and the receiver, even if setup, a query or cancellation fails.
	defer func() {
		mode, modeErr := readMileageMode()
		if modeErr != nil || mode != "VAN" {
			// A HOME-mode transition must leave physical interfaces DOWN;
			// never bring a vehicle bus back UP after the mode selector changes.
			if canInterfacePresentFor(source.interfaceName) {
				if output, downErr := canCommand("link", "set", source.interfaceName, "down"); downErr != nil {
					retErr = errors.Join(retErr, fmt.Errorf("mode changed and %s could not be left DOWN: %s (%w)", source.interfaceName, output, downErr))
				}
			}
			message := "Mode changed or became unverifiable; physical interface was not restarted."
			a.odometerTest.addEvent(OdometerTestEvent{Stage:"mode_changed", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:message})
			retErr = errors.Join(retErr, errOdometerModeChanged)
			return
		}
		restoreErr := setCANListenOnlyFor(source.interfaceName, source.bitrate, true)
		if restoreErr != nil {
			a.odometerTest.addEvent(OdometerTestEvent{Stage:"restoration_failed", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:"CRITICAL: "+restoreErr.Error()})
			log.Printf("CRITICAL: could not restore %s listen-only mode after odometer test: %v", source.interfaceName, restoreErr)
			retErr = errors.Join(retErr, fmt.Errorf("CRITICAL: %s listen-only restoration failed: %w", source.interfaceName, restoreErr))
			return
		}
		a.odometerTest.addEvent(OdometerTestEvent{Stage:"listen_only_restored", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:"Verified listen-only mode restored"})
		if captureWasRunning {
			if restartErr := ensureAutomaticCaptureSource(source); restartErr != nil {
				log.Printf("CRITICAL: listen-only restored but %s receiver could not be prepared: %v", source.interfaceName, restartErr)
				a.odometerTest.addEvent(OdometerTestEvent{Stage:"capture_restart_failed", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:restartErr.Error()})
				retErr = errors.Join(retErr, fmt.Errorf("%s passive receiver restart failed: %w", source.interfaceName, restartErr))
				return
			}
			if restartErr := a.capture.startSource(source); restartErr != nil {
				log.Printf("CRITICAL: listen-only restored but %s passive capture could not restart: %v", source.interfaceName, restartErr)
				a.odometerTest.addEvent(OdometerTestEvent{Stage:"capture_restart_failed", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:restartErr.Error()})
				retErr = errors.Join(retErr, fmt.Errorf("%s passive capture restart failed: %w", source.interfaceName, restartErr))
				return
			}
			newStatus := a.capture.getStatusForInterface(source.interfaceName)
			if newStatus.CaptureID > 0 { captureIDs = append(captureIDs, newStatus.CaptureID) }
			a.odometerTest.addEvent(OdometerTestEvent{Stage:"capture_restarted", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:"Passive capture restarted"})
		}
	}()

	if err := ensureAutomaticCaptureSource(source); err != nil {
		return captureIDs, fmt.Errorf("could not prepare %s in listen-only mode: %w", source.networkName, err)
	}
	if err := setCANListenOnlyFor(source.interfaceName, source.bitrate, false); err != nil {
		return captureIDs, fmt.Errorf("could not enable temporary diagnostic transmission on %s: %w", source.networkName, err)
	}
	a.odometerTest.addEvent(OdometerTestEvent{Stage:"transmit_enabled", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate, Message:"Temporarily disabled listen-only to permit explicitly requested UDS read requests"})

	blockedECUs := make(map[string]bool)
	for _, query := range transitOdometerQueries {
		if query.key != "pcm" || source.interfaceName != "can0" { continue }
		if ctx.Err() != nil { return captureIDs, ctx.Err() }
		if blockedECUs[query.ecu] { continue }
		if modeErr := verifyOdometerInterfaceDuringTest(source); modeErr != nil { return captureIDs, modeErr }
		result, stopECU := runTransitOdometerQuery(ctx, source.interfaceName, query)
		networkKey := "ms"
		if source.interfaceName == "can0" { networkKey = "hs" }
		resultKey := networkKey + "_" + query.key
		a.odometerTest.setResult(resultKey, result, OdometerTestEvent{
			Stage:"diagnostic_query", Network:source.networkName, Interface:source.interfaceName, Bitrate:source.bitrate,
			Message:query.label+" UDS ReadDataByIdentifier",
			RequestID:fmt.Sprintf("0x%03X", query.requestID), ResponseID:fmt.Sprintf("0x%03X", query.responseID), DID:fmt.Sprintf("0x%04X", query.did),
		})
		log.Printf("Odometer discovery %s %s request=0x%03X response=0x%03X DID=0x%04X status=%s raw=%s requested_at=%s received_at=%s",
			source.interfaceName, query.label, query.requestID, query.responseID, query.did, result.Status, result.Raw, result.RequestedAt, result.ReceivedAt)
		if result.Status == "reading" && result.Miles != nil && a.odometer != nil { a.odometer.setReading(*result.Miles) }
		if stopECU { blockedECUs[query.ecu] = true }
	}
	return captureIDs, nil
}


func verifyOdometerInterface(source captureSource) error {
	mode, modeErr := readMileageMode()
	if modeErr != nil || mode != "VAN" { return errOdometerModeChanged }
	if source.interfaceName != "can0" && source.interfaceName != "can1" { return fmt.Errorf("unapproved CAN interface") }
	if err := verifyCANAdapterIdentity(source.interfaceName); err != nil { return fmt.Errorf("%s adapter identity failed: %w", source.interfaceName, err) }
	if !canInterfacePresentFor(source.interfaceName) || !canInterfaceUpFor(source.interfaceName) { return fmt.Errorf("%s is not present and UP", source.interfaceName) }
	details, err := canInterfaceDetailsFor(source.interfaceName)
	if err != nil { return err }
	bitrate, ok := configuredCANBitrate(details)
	if !ok || bitrate != source.bitrate || !canDetailsAreSafeAtBitrate(details, source.bitrate) {
		return fmt.Errorf("%s must be verified at %d bit/s in listen-only mode before testing", source.interfaceName, source.bitrate)
	}
	return nil
}

func verifyOdometerInterfaceDuringTest(source captureSource) error {
	mode, err := readMileageMode()
	if err != nil { return err }
	if mode != "VAN" { return errOdometerModeChanged }
	if err := verifyCANAdapterIdentity(source.interfaceName); err != nil { return fmt.Errorf("%s adapter identity changed during odometer test: %w", source.interfaceName, err) }
	if !canInterfacePresentFor(source.interfaceName) || !canInterfaceUpFor(source.interfaceName) { return fmt.Errorf("%s became unavailable during odometer test", source.interfaceName) }
	details, err := canInterfaceDetailsFor(source.interfaceName)
	if err != nil { return err }
	bitrate, ok := configuredCANBitrate(details)
	if !ok || bitrate != source.bitrate || canDetailsListenOnly(details) {
		return fmt.Errorf("%s bitrate or temporary transmit state changed unexpectedly", source.interfaceName)
	}
	return nil
}

func setCANListenOnlyFor(interfaceName string, bitrate int, listenOnly bool) error {
	if interfaceName != "can0" && interfaceName != "can1" { return fmt.Errorf("refusing unapproved CAN interface %q", interfaceName) }
	if bitrate != 125000 && bitrate != 500000 { return fmt.Errorf("refusing unsupported CAN bitrate %d", bitrate) }
	if err := verifyCANAdapterIdentity(interfaceName); err != nil { return fmt.Errorf("adapter identity check failed: %w", err) }
	if output, err := canCommand("link", "set", interfaceName, "down"); err != nil {
		return fmt.Errorf("bring %s down before changing listen-only: %s (%w)", interfaceName, output, err)
	}
	flag := "off"
	if listenOnly { flag = "on" }
	output, err := canCommand("link", "set", interfaceName, "type", "can", "bitrate", fmt.Sprint(bitrate), "listen-only", flag)
	if err != nil {
		_, _ = canCommand("link", "set", interfaceName, "down")
		return fmt.Errorf("configure %s listen-only=%s: %s (%w)", interfaceName, flag, output, err)
	}
	output, err = canCommand("link", "set", interfaceName, "up")
	if err != nil {
		_, _ = canCommand("link", "set", interfaceName, "down")
		return fmt.Errorf("bring %s up after listen-only change: %s (%w)", interfaceName, output, err)
	}
	details, err := canInterfaceDetailsFor(interfaceName)
	if err != nil {
		_, _ = canCommand("link", "set", interfaceName, "down")
		return err
	}
	configured, ok := configuredCANBitrate(details)
	if !ok || configured != bitrate || canDetailsListenOnly(details) != listenOnly || !canInterfaceUpFor(interfaceName) {
		_, _ = canCommand("link", "set", interfaceName, "down")
		return fmt.Errorf("%s listen-only=%t verification failed; interface left DOWN", interfaceName, listenOnly)
	}
	return nil
}

func runTransitOdometerQuery(parent context.Context, interfaceName string, query odometerQuery) (OdometerDiscoveryResult, bool) {
	ctx, cancel := context.WithTimeout(parent, 2200*time.Millisecond)
	defer cancel()
	result := OdometerDiscoveryResult{Status:"no_response", Display:"No response", RequestedAt:time.Now().UTC().Format(time.RFC3339Nano)}
	fd, err := openTransitUDSSocket(interfaceName, query.requestID, query.responseID)
	if err != nil {
		result.Status, result.Display, result.Raw = "error", "Socket error", err.Error()
		return result, false
	}
	defer syscall.Close(fd)
	// Reproduce the observed FORScan PCM keepalive before the read.
	if interfaceName == "can0" && query.requestID == 0x7E0 && query.did == 0xDD01 {
		result.TesterPresent = "no_response"
		n, err := syscall.Write(fd, []byte{0x3E, 0x00})
		if err != nil || n != 2 {
			result.Status, result.Display = "error", "Tester Present write failed"
			result.TesterPresent = fmt.Sprintf("write: %d bytes, %v", n, err)
			return result, false
		}
		deadline := time.Now().Add(400*time.Millisecond)
		buf := make([]byte, 64)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			n, err := syscall.Read(fd, buf)
			if err == nil {
				result.TesterPresent = strings.ToUpper(hex.EncodeToString(buf[:n]))
				break
			}
			if !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
				result.TesterPresent = err.Error()
				break
			}
		}
	}
	if ctx.Err() != nil { return result, false }
	request := []byte{0x22, byte(query.did >> 8), byte(query.did)}
	n, err := syscall.Write(fd, request)
	if err != nil || n != len(request) {
		result.Status, result.Display = "error", "Request failed"
		if err != nil { result.Raw = err.Error() } else { result.Raw = fmt.Sprintf("Short request write: %d of %d bytes", n, len(request)) }
		return result, false
	}
	response := make([]byte, 64)
	for {
		if ctx.Err() != nil { return result, false }
		n, readErr := syscall.Read(fd, response)
		if readErr == nil {
			payload := response[:n]
			if len(payload) >= 2 && (payload[0] == 0x7E || (len(payload) >= 3 && payload[0] == 0x7F && payload[1] == 0x3E)) { continue }
			result.ReceivedAt = time.Now().UTC().Format(time.RFC3339Nano)
			result.Raw = strings.ToUpper(hex.EncodeToString(payload))
			decoded, stopECU := decodeTransitOdometerResponse(query, payload)
			decoded.RequestedAt, decoded.ReceivedAt = result.RequestedAt, result.ReceivedAt
			decoded.TesterPresent = result.TesterPresent
			return decoded, stopECU
		}
		if errors.Is(readErr, syscall.EAGAIN) || errors.Is(readErr, syscall.EWOULDBLOCK) || errors.Is(readErr, syscall.EINTR) { continue }
		result.Status, result.Display, result.Raw = "error", "Read error", readErr.Error()
		return result, false
	}
}

func openTransitUDSSocket(interfaceName string, requestID, responseID uint32) (int, error) {
	if interfaceName != "can0" && interfaceName != "can1" { return -1, fmt.Errorf("unapproved ISO-TP interface %q", interfaceName) }
	iface, err := net.InterfaceByName(interfaceName)
	if err != nil { return -1, fmt.Errorf("find %s: %w", interfaceName, err) }
	fd, err := syscall.Socket(29, syscall.SOCK_DGRAM, 6)
	if err != nil { return -1, fmt.Errorf("open ISO-TP socket: %w", err) }
	// ISO-TP TX padding: classic eight-byte diagnostic CAN frames, zero fill.
	// Linux can_isotp_options is 12 bytes: flags=0x004, frame_txtime=0,
	// ext_address=0, txpad_content=0, rxpad_content=0, rx_ext_address=0.
	if err := syscall.SetsockoptString(fd, 106, 1, "\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"); err != nil { _ = syscall.Close(fd); return -1, fmt.Errorf("configure ISO-TP TX padding: %w", err) }
	address := sockaddrCANISOTP{Family:29, Ifindex:int32(iface.Index), RxID:responseID, TxID:requestID}
	_, _, errno := syscall.Syscall(syscall.SYS_BIND, uintptr(fd), uintptr(unsafe.Pointer(&address)), unsafe.Sizeof(address))
	if errno != 0 { _ = syscall.Close(fd); return -1, fmt.Errorf("bind ISO-TP socket 0x%03X/0x%03X on %s: %w", requestID, responseID, interfaceName, errno) }
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec:100000}); err != nil {
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("set ISO-TP receive timeout: %w", err)
	}
	return fd, nil
}

func decodeTransitOdometerResponse(query odometerQuery, payload []byte) (OdometerDiscoveryResult, bool) {
	result := OdometerDiscoveryResult{Status:"unexpected_response", Display:"Unexpected response", Raw:strings.ToUpper(hex.EncodeToString(payload))}
	if len(payload) >= 3 && payload[0] == 0x7F && payload[1] == 0x22 {
		result.Status, result.NRC = "negative_response", fmt.Sprintf("%02X", payload[2])
		result.Display = "Rejected · NRC 0x" + result.NRC
		return result, true
	}
	if len(payload) < 6 || payload[0] != 0x62 || payload[1] != byte(query.did>>8) || payload[2] != byte(query.did) { return result, false }
	raw := uint32(payload[3])<<16 | uint32(payload[4])<<8 | uint32(payload[5])
	if raw == 0 || raw == 0xFFFFFF {
		result.Status, result.Display = "invalid_value", "No valid data"
		return result, false
	}
	km := float64(raw) * query.scale
	miles := km * 0.621371192237334
	result.Status, result.KM, result.Miles = "reading", &km, &miles
	result.Display = fmt.Sprintf("%.1f km · %.1f mi", km, miles)
	return result, false
}

func (a *App) readPassiveOdometerCandidates(captureIDs []int64) ([]OdometerPassiveFrame, error) {
	if len(captureIDs) == 0 { return []OdometerPassiveFrame{}, nil }
	placeholders := strings.TrimRight(strings.Repeat("?,", len(captureIDs)), ",")
	frames := make([]OdometerPassiveFrame, 0)
	// Query each candidate ID separately so a high-rate 0x430 stream cannot
	// crowd every 0x3A0 sample out of the report (or vice versa).
	for _, candidateID := range []int{0x430, 0x3A0} {
		args := make([]interface{}, 0, len(captureIDs)+1)
		for _, id := range captureIDs { args = append(args, id) }
		args = append(args, candidateID)
		query := "SELECT timestamp, can_id, data FROM can_frames WHERE capture_id IN ("+placeholders+") AND can_id=? AND is_extended=0 AND is_remote=0 AND is_error=0 ORDER BY id DESC LIMIT 500"
		rows, err := a.db.Query(query, args...)
		if err != nil { return nil, err }
		for rows.Next() {
			var timestamp string
			var canID int
			var data []byte
			if err := rows.Scan(&timestamp, &canID, &data); err != nil { rows.Close(); return nil, err }
			frames = append(frames, decodePassiveOdometerFrame(timestamp, canID, data))
		}
		rowsErr := rows.Err()
		_ = rows.Close()
		if rowsErr != nil { return nil, rowsErr }
	}
	return frames, nil
}

func decodePassiveOdometerFrame(timestamp string, canID int, data []byte) OdometerPassiveFrame {
	frame := OdometerPassiveFrame{Timestamp:timestamp, CANID:fmt.Sprintf("0x%03X", canID), Data:strings.ToUpper(hex.EncodeToString(data))}
	if canID == 0x430 && len(data) >= 6 {
		first := uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3])
		second := uint32(data[3])<<16 | uint32(data[4])<<8 | uint32(data[5])
		frame.Byte1To3KM, frame.Byte3To5KM = &first, &second
	}
	if canID == 0x3A0 && len(data) >= 6 {
		value := uint32(data[3])<<16 | uint32(data[4])<<8 | uint32(data[5])
		frame.Byte3To5KM = &value
	}
	return frame
}

 // Fail closed until the exploratory request set has separately reviewed
 // vehicle identity, operating conditions and operator authorisation.
 // This does not change ordinary mileage acquisition or saved reports.
 func (a *App) checkExploratoryOdometerSafety(ctx context.Context) error {
    const reason = "Exploratory odometer transmission disabled pending verified safety approval"
    if _,err:=a.db.ExecContext(ctx,"INSERT INTO transmission_audit(action,reason) VALUES('blocked',?)",reason);err!=nil{
        return fmt.Errorf("Exploratory odometer transmission denied: safety audit unavailable")
    }
    return fmt.Errorf("%s",reason)
 }
