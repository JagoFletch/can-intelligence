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
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

type OdometerDiscoveryResult struct {
	Display string   `json:"display"`
	Status  string   `json:"status"`
	Raw     string   `json:"raw,omitempty"`
	KM      *float64 `json:"km,omitempty"`
	Miles   *float64 `json:"miles,omitempty"`
	NRC     string   `json:"nrc,omitempty"`
	RequestedAt string `json:"requested_at,omitempty"`
	ReceivedAt string `json:"received_at,omitempty"`
}

type OdometerDiscoveryState struct {
	mu      sync.RWMutex
	running bool
	status  string
	results map[string]OdometerDiscoveryResult
	cancel  context.CancelFunc
}

func NewOdometerDiscoveryState() *OdometerDiscoveryState {
	return &OdometerDiscoveryState{status: "Not run", results: emptyOdometerResults()}
}

func emptyOdometerResults() map[string]OdometerDiscoveryResult {
	return map[string]OdometerDiscoveryResult{
		"pcm":      {Display: "Not tested", Status: "not_tested"},
		"abs":      {Display: "Not tested", Status: "not_tested"},
		"ipc_dd01": {Display: "Not tested", Status: "not_tested"},
		"ipc_404c": {Display: "Not tested", Status: "not_tested"},
	}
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
	s.status = "Testing…"
	s.results = emptyOdometerResults()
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

func (s *OdometerDiscoveryState) setResult(key string, result OdometerDiscoveryResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[key] = result
}

func (s *OdometerDiscoveryState) finish(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	s.cancel = nil
	s.running = false
	switch {
	case errors.Is(err, context.Canceled):
		s.status = "Stopped"
	case err != nil:
		s.status = "Test finished with an error: " + err.Error()
	default:
		s.status = "Test complete"
	}
}

func (s *OdometerDiscoveryState) snapshot() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	summary := "ODO · Not tested"
	if s.running {
		summary = "ODO · Testing…"
	} else if s.status == "Test complete" {
		if result, ok := s.results["pcm"]; ok && result.KM != nil {
			summary = fmt.Sprintf("ODO · %.0f km", *result.KM)
		} else if result, ok := s.results["abs"]; ok && result.KM != nil {
			summary = fmt.Sprintf("ODO · %.0f km", *result.KM)
		} else {
			summary = "ODO · Test complete"
		}
	} else if s.status == "Stopped" {
		summary = "ODO · Stopped"
	}
	results := make(map[string]OdometerDiscoveryResult, len(s.results))
	for key, value := range s.results {
		results[key] = value
	}
	return map[string]interface{}{"running": s.running, "status": s.status, "summary": summary, "results": results}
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
		var request struct {
			Action string `json:"action"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid request"})
			return
		}
		switch request.Action {
		case "start":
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
	label       string
	requestID   uint32
	responseID  uint32
	did         uint16
	scale       float64
}

var transitOdometerQueries = []odometerQuery{
	{key: "pcm", label: "PCM", requestID: 0x7E0, responseID: 0x7E8, did: 0xDD01, scale: 1},
	{key: "abs", label: "ABS", requestID: 0x760, responseID: 0x768, did: 0xDD01, scale: 1},
	{key: "ipc_dd01", label: "Cluster DD01", requestID: 0x720, responseID: 0x728, did: 0xDD01, scale: 1},
	{key: "ipc_404c", label: "Cluster 404C", requestID: 0x720, responseID: 0x728, did: 0x404C, scale: 0.1},
}

func (a *App) runOdometerDiscovery(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	mode, modeErr := readMileageMode()
	source, err := selectedCaptureSource()
	if modeErr != nil {
		err = modeErr
	}
	if err == nil && (mode != "VAN" || source.networkType != "physical" || source.interfaceName != "can0") {
		err = fmt.Errorf("the odometer test is available only in VAN mode on HS-CAN")
	}
	if err == nil {
		err = verifyCANAdapterIdentity("can0")
	}
	if err == nil && (!canInterfacePresent() || !canInterfaceUp()) {
		err = fmt.Errorf("HS-CAN interface can0 is not present and UP")
	}

	var bitrate int
	if err == nil {
		details := canInterfaceDetails()
		var ok bool
		bitrate, ok = configuredCANBitrate(details)
		if !ok || bitrate != automaticHSCanBitrate || !canDetailsAreSafeAtBitrate(details, bitrate) {
			err = fmt.Errorf("HS-CAN bitrate and listen-only state are not verified")
		}
	}
	if err != nil {
		a.odometerTest.finish(err)
		return
	}

	captureWasRunning := a.capture.getStatusForInterface("can0").Running
	if captureWasRunning {
		if err = a.capture.stopAndWaitInterface("can0"); err != nil {
			a.odometerTest.finish(fmt.Errorf("could not pause HS-CAN capture: %w", err))
			return
		}
	}
	defer func() {
		if captureWasRunning {
			current, sourceErr := selectedCaptureSource()
			if sourceErr == nil && current.networkType == "physical" && current.interfaceName == "can0" {
				if setupErr := ensureAutomaticCaptureSource(current); setupErr != nil {
					log.Printf("CRITICAL: could not restore passive HS-CAN receiver after odometer test: %v", setupErr)
				} else if startErr := a.capture.startSource(current); startErr != nil {
					log.Printf("CRITICAL: could not restart passive HS-CAN capture after odometer test: %v", startErr)
				}
			}
		}
	}()

	if err = ensureAutomaticCaptureSource(source); err != nil {
		a.odometerTest.finish(fmt.Errorf("could not verify passive HS-CAN setup: %w", err))
		return
	}
	if err = setCANListenOnly(bitrate, false); err != nil {
		a.odometerTest.finish(fmt.Errorf("could not enable the temporary diagnostic request mode: %w", err))
		return
	}

	restored := false
	restore := func() error {
		if restored {
			return nil
		}
		if restoreErr := setCANListenOnly(bitrate, true); restoreErr != nil {
			return restoreErr
		}
		restored = true
		return nil
	}
	defer func() {
		if !restored {
			if restoreErr := restore(); restoreErr != nil {
				log.Printf("CRITICAL: failed to restore HS-CAN listen-only mode after odometer test: %v", restoreErr)
			}
		}
	}()

	for _, query := range transitOdometerQueries {
		if ctx.Err() != nil {
			err = ctx.Err()
			break
		}
		if modeErr := verifyOdometerTestMode(bitrate); modeErr != nil {
			err = modeErr
			break
		}
		result, stopAfter := runTransitOdometerQuery(ctx, query)
		log.Printf("Odometer discovery %s request=0x%03X response=0x%03X DID=0x%04X status=%s raw=%s requested_at=%s received_at=%s", query.label, query.requestID, query.responseID, query.did, result.Status, result.Raw, result.RequestedAt, result.ReceivedAt)
		a.odometerTest.setResult(query.key, result)
		if stopAfter {
			break
		}
	}
	if restoreErr := restore(); restoreErr != nil {
		err = fmt.Errorf("odometer test finished but HS-CAN listen-only restoration failed: %w", restoreErr)
	}
	a.odometerTest.finish(err)
}

func runTransitOdometerQuery(parent context.Context, query odometerQuery) (OdometerDiscoveryResult, bool) {
	ctx, cancel := context.WithTimeout(parent, 1400*time.Millisecond)
	defer cancel()
	result := OdometerDiscoveryResult{Status: "no_response", Display: "No response", RequestedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	fd, err := openTransitUDSSocket("can0", query.requestID, query.responseID)
	if err != nil {
		result.Status = "error"
		result.Display = "Socket error"
		result.Raw = err.Error()
		return result, false
	}
	defer syscall.Close(fd)

	request := []byte{0x22, byte(query.did >> 8), byte(query.did)}
	n, err := syscall.Write(fd, request)
	if err != nil || n != len(request) {
		result.Status = "error"
		result.Display = "Request failed"
		if err != nil {
			result.Raw = err.Error()
		} else {
			result.Raw = fmt.Sprintf("Short request write: %d of %d bytes", n, len(request))
		}
		return result, false
	}

	response := make([]byte, 64)
	for {
		if ctx.Err() != nil {
			return result, false
		}
		n, readErr := syscall.Read(fd, response)
		if readErr == nil {
			payload := response[:n]
			result.ReceivedAt = time.Now().UTC().Format(time.RFC3339Nano)
			result.Raw = strings.ToUpper(hex.EncodeToString(payload))
			decoded, stopAfter := decodeTransitOdometerResponse(query, payload)
			decoded.RequestedAt = result.RequestedAt
			decoded.ReceivedAt = result.ReceivedAt
			return decoded, stopAfter
		}
		if errors.Is(readErr, syscall.EAGAIN) || errors.Is(readErr, syscall.EWOULDBLOCK) || errors.Is(readErr, syscall.EINTR) {
			continue
		}
		result.Status = "error"
		result.Display = "Read error"
		result.Raw = readErr.Error()
		return result, false
	}
}

func openTransitUDSSocket(interfaceName string, requestID, responseID uint32) (int, error) {
	iface, err := net.InterfaceByName(interfaceName)
	if err != nil {
		return -1, fmt.Errorf("find %s: %w", interfaceName, err)
	}
	fd, err := syscall.Socket(29, syscall.SOCK_DGRAM, 6)
	if err != nil {
		return -1, fmt.Errorf("open ISO-TP socket: %w", err)
	}
	address := sockaddrCANISOTP{
		Family:  29,
		Ifindex: int32(iface.Index),
		RxID:    responseID,
		TxID:    requestID,
	}
	_, _, errno := syscall.Syscall(syscall.SYS_BIND, uintptr(fd), uintptr(unsafe.Pointer(&address)), unsafe.Sizeof(address))
	if errno != 0 {
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("bind ISO-TP socket 0x%03X/0x%03X: %w", requestID, responseID, errno)
	}
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 100000}); err != nil {
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("set ISO-TP receive timeout: %w", err)
	}
	return fd, nil
}


func decodeTransitOdometerResponse(query odometerQuery, payload []byte) (OdometerDiscoveryResult, bool) {
	result := OdometerDiscoveryResult{Status: "unexpected_response", Display: "Unexpected response", Raw: strings.ToUpper(hex.EncodeToString(payload))}
	if len(payload) >= 3 && payload[0] == 0x7F && payload[1] == 0x22 {
		result.Status = "negative_response"
		result.NRC = fmt.Sprintf("%02X", payload[2])
		result.Display = "Rejected · NRC 0x" + result.NRC
		return result, true
	}
	if len(payload) < 6 || payload[0] != 0x62 || payload[1] != byte(query.did>>8) || payload[2] != byte(query.did) {
		return result, false
	}
	raw := uint32(payload[3])<<16 | uint32(payload[4])<<8 | uint32(payload[5])
	if raw == 0 || raw == 0xFFFFFF {
		result.Status = "invalid_value"
		result.Display = "No valid data"
		return result, false
	}
	km := float64(raw) * query.scale
	miles := km * 0.621371192237334
	result.Status = "reading"
	result.KM = &km
	result.Miles = &miles
	result.Display = fmt.Sprintf("%.1f km · %.1f mi", km, miles)
	return result, false
}


func verifyOdometerTestMode(expectedBitrate int) error {
	mode, err := readMileageMode()
	if err != nil {
		return err
	}
	if mode != "VAN" {
		return errOdometerModeChanged
	}
	source, err := selectedCaptureSource()
	if err != nil {
		return err
	}
	if source.networkType != "physical" || source.interfaceName != "can0" {
		return errOdometerModeChanged
	}
	if err := verifyCANAdapterIdentity("can0"); err != nil {
		return fmt.Errorf("HS-CAN adapter identity changed during odometer test: %w", err)
	}
	if !canInterfacePresent() || !canInterfaceUp() {
		return fmt.Errorf("HS-CAN interface became unavailable during odometer test")
	}
	details := canInterfaceDetails()
	bitrate, ok := configuredCANBitrate(details)
	if !ok || bitrate != expectedBitrate {
		return fmt.Errorf("HS-CAN bitrate changed during odometer test")
	}
	return nil
}
