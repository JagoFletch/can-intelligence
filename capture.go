package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

type CaptureManager struct {
	db       *sql.DB
	mu       sync.Mutex
	sessions map[string]*captureSession
	statuses map[string]CaptureStatus
	gpsPosition gpsPositionSample
	gpsFixAt time.Time
	gpsFixCaptureID int64
	gpsFaultAt time.Time
	gpsFaultCaptureID int64
	gpsFault bool
	liveSignals map[string]map[string]liveSignalSample
 researchEntries []researchLiveEntry
 researchByKey map[researchLiveKey][]researchLiveEntry
 gear gearObservation
	passiveOdometerKM uint32
	passiveOdometerAt time.Time
	passiveOdometerCaptureID int64
	parkingSample parkingReading
	parkingCaptureID int64
	parkingAt time.Time
	parkingStableSince [4]time.Time
	sessionOnly bool
	recording map[string]bool
	activityMu sync.Mutex
 catalogue *signalCatalogue
}

type captureSession struct {
	id            int64
	interfaceName string
	networkID     int64
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
}

type CaptureStatus struct {
	Running        bool   `json:"running"`
	CaptureID      int64  `json:"capture_id"`
	Interface      string `json:"interface"`
	StartedAt      string `json:"started_at"`
	FramesReceived int64  `json:"frames_received"`
	FramesQueued int64 `json:"frames_queued"`
	FramesSaved    int64  `json:"frames_saved"`
	LastFrameAt    string `json:"last_frame_at"`
	Error          string `json:"error"`
}

type CapturedFrame struct {
	ID        int64  `json:"id"`
	Timestamp string `json:"timestamp"`
	Interface string `json:"interface"`
	CANID     uint32 `json:"can_id"`
	CANIDHex  string `json:"can_id_hex"`
	Extended  bool   `json:"extended"`
	Remote    bool   `json:"remote"`
	Error     bool   `json:"error"`
	DLC       int    `json:"dlc"`
	Data      string `json:"data"`
}

type parsedCANFrame struct {
	timestamp   string
	timestampNS int64
	iface       string
	canID       uint32
	extended    bool
	remote      bool
	error       bool
	dlc         int
	data        []byte
}

func NewCaptureManager(db *sql.DB) *CaptureManager {
	return &CaptureManager{
		db:       db,
		sessions: make(map[string]*captureSession),
		recording: make(map[string]bool),
		statuses: make(map[string]CaptureStatus),
	}
}

// decodePassiveTransitOdometer is the explicitly authorised provisional
// HS-CAN 0x342 interpretation. Never infer other signals here.
func decodePassiveTransitOdometer(frame parsedCANFrame) (uint32, bool) {
	if frame.iface != "can0" || frame.canID != 0x342 || frame.extended || frame.remote || frame.error || frame.dlc != 8 || len(frame.data) != 8 {
		return 0, false
	}
	km := uint32(frame.data[5])<<16 | uint32(frame.data[6])<<8 | uint32(frame.data[7])
	return km, km != 0 && km != 0xFFFFFF
}

// Return only fresh observations from the currently running capture.
func (m *CaptureManager) passiveOdometer() (uint32, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	status := m.statuses["can0"]
	if !status.Running || status.CaptureID != m.passiveOdometerCaptureID || m.passiveOdometerAt.IsZero() || time.Since(m.passiveOdometerAt) > 5*time.Second {
		return 0, false
	}
	return m.passiveOdometerKM, true
}

func (m *CaptureManager) getStatusForInterface(name string) CaptureStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	status, ok := m.statuses[name]
	if !ok {
		return CaptureStatus{Interface: name}
	}
	return status
}

// getStatus preserves the legacy single-status API while reporting whether
// any independently managed receiver is running.
func (m *CaptureManager) getStatus() CaptureStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	var primary CaptureStatus
	primary.Interface = "None"
	var received, saved int64
	var lastError string
	for _, name := range []string{"can0", "can1", "vcan0"} {
		status, ok := m.statuses[name]
		if !ok {
			continue
		}
		received += status.FramesReceived
		saved += status.FramesSaved
		if status.Error != "" {
			lastError = status.Error
		}
		if status.Running && !primary.Running {
			primary = status
		}
	}
	if primary.Interface == "None" {
		return CaptureStatus{Interface: "None", FramesReceived: received, FramesSaved: saved, Error: lastError}
	}
	primary.FramesReceived = received
	primary.FramesSaved = saved
	if lastError != "" {
		primary.Error = lastError
	}
	return primary
}

func parseCandumpLine(line string, expectedInterface string) (parsedCANFrame, error) {
	fields := strings.Fields(line)
	if expectedInterface != "vcan0" && expectedInterface != "can0" && expectedInterface != "can1" {
		return parsedCANFrame{}, fmt.Errorf("unsupported expected interface %q", expectedInterface)
	}
	if len(fields) != 3 {
		return parsedCANFrame{}, fmt.Errorf("unexpected candump line")
	}

	if !strings.HasPrefix(fields[0], "(") || !strings.HasSuffix(fields[0], ")") {
		return parsedCANFrame{}, fmt.Errorf("invalid timestamp")
	}

	timestampNS, err := parseCandumpTimestamp(strings.Trim(fields[0], "()"))
	if err != nil {
		return parsedCANFrame{}, fmt.Errorf("invalid timestamp: %w", err)
	}
	timestamp := time.Unix(0, timestampNS).UTC().Format(time.RFC3339Nano)

	if fields[1] != expectedInterface {
		return parsedCANFrame{}, fmt.Errorf("unexpected interface")
	}

	parts := strings.SplitN(fields[2], "#", 2)
	if len(parts) != 2 || parts[0] == "" {
		return parsedCANFrame{}, fmt.Errorf("invalid CAN frame")
	}

	idText := parts[0]
	if len(idText) != 3 && len(idText) != 8 {
		return parsedCANFrame{}, fmt.Errorf("unexpected CAN identifier width")
	}

	id, err := strconv.ParseUint(idText, 16, 32)
	if err != nil {
		return parsedCANFrame{}, fmt.Errorf("invalid CAN identifier: %w", err)
	}

	frame := parsedCANFrame{
		timestamp:   timestamp,
		timestampNS: timestampNS,
		iface:       expectedInterface,
		canID:       uint32(id),
		extended:    len(idText) == 8,
	}
	// candump prints the SocketCAN CAN_ERR_FLAG in the identifier's high
	// bits. Do not misclassify an error frame as an extended data message.
	if frame.canID&0x20000000 != 0 {
		frame.error = true
		frame.extended = false
		frame.canID &= 0x1fffffff
	} else if frame.extended {
		if frame.canID > 0x1fffffff {
			return parsedCANFrame{}, fmt.Errorf("extended CAN identifier exceeds 29 bits")
		}
	} else if frame.canID > 0x7ff {
		return parsedCANFrame{}, fmt.Errorf("standard CAN identifier exceeds 11 bits")
	}

	payload := parts[1]

	// Remote frames have no data bytes. candump represents these as #R
	// or #R followed by the requested DLC.
	if strings.HasPrefix(payload, "R") {
		frame.remote = true
		frame.data = []byte{}
		dlcText := strings.TrimPrefix(payload, "R")
		if dlcText != "" {
			dlc, parseErr := strconv.Atoi(dlcText)
			if parseErr != nil || dlc < 0 || dlc > 8 {
				return parsedCANFrame{}, fmt.Errorf("invalid remote-frame DLC")
			}
			frame.dlc = dlc
		}
		return frame, nil
	}

	data, err := hex.DecodeString(payload)
	if err != nil {
		return parsedCANFrame{}, fmt.Errorf("invalid frame data: %w", err)
	}
	if len(data) > 8 {
		return parsedCANFrame{}, fmt.Errorf("frame exceeds Classical CAN payload size")
	}

	frame.data = data
	frame.dlc = len(data)
	return frame, nil
}

func parseCandumpTimestamp(value string) (int64, error) {
	parts := strings.Split(value, ".")
	if len(parts) > 2 || parts[0] == "" {
		return 0, fmt.Errorf("invalid timestamp format")
	}

	seconds, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || seconds < 0 {
		return 0, fmt.Errorf("invalid timestamp seconds")
	}

	var nanoseconds int64
	if len(parts) == 2 {
		fraction := parts[1]
		if len(fraction) == 0 || len(fraction) > 9 {
			return 0, fmt.Errorf("timestamp fraction must contain 1 to 9 digits")
		}
		for _, digit := range fraction {
			if digit < '0' || digit > '9' {
				return 0, fmt.Errorf("invalid timestamp fraction")
			}
		}
		fraction += strings.Repeat("0", 9-len(fraction))
		nanoseconds, err = strconv.ParseInt(fraction, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid timestamp fraction")
		}
	}

	if seconds > (int64(^uint64(0)>>1)-nanoseconds)/1e9 {
		return 0, fmt.Errorf("timestamp exceeds supported range")
	}

	return seconds*1e9 + nanoseconds, nil
}

func interfaceIsUp(name string) bool {
	if name != "vcan0" && name != "can0" && name != "can1" {
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "ip", "-o", "link", "show", "dev", name).CombinedOutput()
	if err != nil {
		return false
	}

	line := string(output)
	start := strings.Index(line, "<")
	end := strings.Index(line, ">")
	if start < 0 || end <= start {
		return false
	}

	for _, flag := range strings.Split(line[start+1:end], ",") {
		if flag == "UP" {
			return true
		}
	}
	return false
}

func (m *CaptureManager) start() error {
	source, err := selectedCaptureSource()
	if err != nil {
		return fmt.Errorf("cannot select capture source: %w", err)
	}
	return m.startSource(source)
}

func (m *CaptureManager) startSource(source captureSource) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.sessions[source.interfaceName] != nil {
		return fmt.Errorf("a capture is already running on %s", source.interfaceName)
	}

	if !interfaceIsUp(source.interfaceName) {
		return fmt.Errorf("%s is not already UP; the capture engine will not configure interfaces", source.interfaceName)
	}

	if source.networkType == "physical" {
		if source.interfaceName != "can0" && source.interfaceName != "can1" {
			return fmt.Errorf("physical capture source is not an approved vehicle CAN interface")
		}
		if err := verifyCANAdapterIdentity(source.interfaceName); err != nil {
			return fmt.Errorf("physical CAN adapter identity check failed: %w", err)
		}
		details, err := canInterfaceDetailsFor(source.interfaceName)
		if err != nil {
			return err
		}
		if source.bitrate != 125000 && source.bitrate != 500000 {
			return fmt.Errorf("%s bitrate has not been established; refusing to start capture", source.interfaceName)
		}
		bitrate, supported := configuredCANBitrate(details)
		if !supported || bitrate != source.bitrate || !canDetailsAreSafeAtBitrate(details, source.bitrate) {
			return fmt.Errorf("%s must be configured at its established bitrate in listen-only mode", source.interfaceName)
		}
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)

	var bitrateValue interface{}
	if source.bitrate > 0 {
		bitrateValue = source.bitrate
	}

	_, err := m.db.Exec(`
		INSERT INTO networks
			(name, interface, bitrate, description, created_at,
			 network_type, network_key)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(network_key) DO NOTHING
	`,
		source.networkName,
		source.interfaceName,
		bitrateValue,
		source.description,
		now,
		source.networkType,
		source.networkKey,
	)
	if err != nil {
		return fmt.Errorf("cannot register capture network: %w", err)
	}

	var networkID int64
	if err := m.db.QueryRow(
		`SELECT id FROM networks
		 WHERE network_key = ? AND network_type = ? AND interface = ?`,
		source.networkKey,
		source.networkType,
		source.interfaceName,
	).Scan(&networkID); err != nil {
		return fmt.Errorf("cannot find the selected capture network: %w", err)
	}

	result, err := m.db.Exec(`
		INSERT INTO captures
			(started_at, interface, bitrate, mode, description, network_id)
		VALUES (?, ?, ?, ?, ?, ?)
	`,
		now,
		source.interfaceName,
		bitrateValue,
		source.mode,
		source.description,
		networkID,
	)
	if err != nil {
		return fmt.Errorf("cannot create capture record: %w", err)
	}

	captureID, err := result.LastInsertId()
	if err != nil {
		return fmt.Errorf("cannot read capture ID: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, "candump", "-L", source.interfaceName)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		_, _ = m.db.Exec(
			`UPDATE captures SET ended_at = ? WHERE id = ?`,
			time.Now().UTC().Format(time.RFC3339Nano),
			captureID,
		)
		return fmt.Errorf("cannot open candump output: %w", err)
	}

	if err := cmd.Start(); err != nil {
		cancel()
		_, _ = m.db.Exec(
			`UPDATE captures SET ended_at = ? WHERE id = ?`,
			time.Now().UTC().Format(time.RFC3339Nano),
			captureID,
		)
		return fmt.Errorf("cannot start candump: %w", err)
	}

	session := &captureSession{
		id:            captureID,
		networkID:     networkID,
		interfaceName: source.interfaceName,
		ctx:           ctx,
		cancel:        cancel,
		done:          make(chan struct{}),
	}

	m.sessions[source.interfaceName] = session
	m.statuses[source.interfaceName] = CaptureStatus{
		Running:   true,
		CaptureID: captureID,
		Interface: source.interfaceName,
		StartedAt: now,
	}

	go m.runCapture(session, cmd, stdout)
	return nil
}

func (m *CaptureManager) runCapture(session *captureSession, cmd *exec.Cmd, stdout interface{ Read([]byte) (int, error) }) {
	defer close(session.done)

	lines := make(chan string, 256)
	scanErrors := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), 65536)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		scanErrors <- scanner.Err()
		close(lines)
	}()

	batch := make([]parsedCANFrame, 0, 100)
	captureMetadataUpdatesDisabled := false
	catalogueUpdatesDisabled := false
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	flush := func() bool {
		if len(batch) == 0 {
			return true
		}

		tx, err := m.db.Begin()
		if err != nil {
			m.setCaptureError(session.interfaceName, err)
			return false
		}

		stmt, err := tx.Prepare(`
			INSERT INTO can_frames
				(capture_id, timestamp, interface, can_id,
				 is_extended, is_remote, is_error, dlc, data)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`)
		if err != nil {
			_ = tx.Rollback()
			m.setCaptureError(session.interfaceName, err)
			return false
		}

		for _, frame := range batch {
			extended := 0
			remote := 0
			errorFrame := 0
			if frame.extended {
				extended = 1
			}
			if frame.remote {
				remote = 1
			}
			if frame.error {
				errorFrame = 1
			}

			if _, err := stmt.Exec(
				session.id,
				frame.timestamp,
				frame.iface,
				frame.canID,
				extended,
				remote,
				errorFrame,
				frame.dlc,
				frame.data,
			); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				m.setCaptureError(session.interfaceName, err)
				return false
			}
		}

		_ = stmt.Close()

		// Commit raw evidence independently of derived capture metadata.
		if err := tx.Commit(); err != nil {
			m.setCaptureError(session.interfaceName, err)
			return false
		}

		// Raw frames are the primary evidence. Commit them before updating the
		// derived factual message catalogue so a catalogue/schema problem can
		// never roll back already received CAN frames or stop raw capture.
		m.mu.Lock()
		status := m.statuses[session.interfaceName]
		status.FramesSaved += int64(len(batch))
		m.statuses[session.interfaceName] = status
		m.mu.Unlock()

		if !captureMetadataUpdatesDisabled {
			metadataTx, metadataErr := m.db.Begin()
			if metadataErr == nil {
				_, metadataErr = metadataTx.Exec(
					`UPDATE captures SET frame_count = frame_count + ? WHERE id = ?`,
					len(batch), session.id,
				)
				if metadataErr == nil {
					metadataErr = metadataTx.Commit()
				} else {
					_ = metadataTx.Rollback()
				}
			}
			if metadataErr != nil {
				captureMetadataUpdatesDisabled = true
				log.Printf("Capture frame-count updates disabled for capture %d; raw frames were retained: %v", session.id, metadataErr)
			}
		}

		if !catalogueUpdatesDisabled {
			catalogueTx, catalogueErr := m.db.Begin()
			if catalogueErr == nil {
				for _, frame := range batch {
					if frame.error {
						continue
					}
					if catalogueErr = updateMessageDiscovery(catalogueTx, session.networkID, frame); catalogueErr != nil {
						break
					}
				}
				if catalogueErr == nil {
					catalogueErr = catalogueTx.Commit()
				} else {
					_ = catalogueTx.Rollback()
				}
			}
			if catalogueErr != nil {
				catalogueUpdatesDisabled = true
				log.Printf("CAN message catalogue update disabled for capture %d; raw frames were retained: %v", session.id, catalogueErr)
			}
		}

		batch = batch[:0]
		return true
	}

	storageFailed := false
	for lines != nil {
		select {
		case <-ticker.C:
			if !storageFailed && !flush() {
				storageFailed = true
				session.cancel()
			}
		case line, ok := <-lines:
			if !ok {
				lines = nil
				continue
			}
			if storageFailed {
				continue
			}
			frame, err := parseCandumpLine(line, session.interfaceName)
			if err != nil {
				m.setCaptureError(session.interfaceName, err)
				continue
			}
			m.mu.Lock()
			status := m.statuses[session.interfaceName]
			status.FramesReceived++
			if !m.sessionOnly || m.recording[session.interfaceName] {
				batch = append(batch, frame)
				status.FramesQueued++
			}
			status.LastFrameAt = frame.timestamp
			if km, ok := decodePassiveTransitOdometer(frame); ok {
				m.passiveOdometerKM = km
				m.passiveOdometerAt = time.Now()
				m.passiveOdometerCaptureID = session.id
			}
			m.observeLiveSignalsLocked(frame, session.id, time.Now())
			m.observeGPSLocked(frame,session.id,time.Now())
			if reading, ok := decodeParkingReading(frame); ok {
				now:=time.Now()
				for i:=range reading.Raw {
				 if !reading.Active || !m.parkingSample.Active || m.parkingCaptureID!=session.id || now.Sub(m.parkingAt)>750*time.Millisecond || reading.Raw[i]!=m.parkingSample.Raw[i] || m.parkingStableSince[i].IsZero(){m.parkingStableSince[i]=now}
				}
				m.parkingSample = reading
				m.parkingCaptureID = session.id
				m.parkingAt = now
			}
			m.statuses[session.interfaceName] = status
			m.mu.Unlock()
            // Existing live decoders have already processed this frame.
            m.catalogue.offer(frame,session.id)
			if len(batch) >= 100 && !flush() {
				storageFailed = true
				session.cancel()
			}
		}
	}
	if err := <-scanErrors; err != nil {
		m.setCaptureError(session.interfaceName, err)
		session.cancel()
	}

	if !storageFailed {
		if !flush() {
			storageFailed = true
			session.cancel()
		}
	}
	waitErr := cmd.Wait()

	if session.ctx.Err() == nil {
		if waitErr != nil {
			m.setCaptureError(session.interfaceName, fmt.Errorf("candump exited unexpectedly: %w", waitErr))
		} else {
			m.setCaptureError(session.interfaceName, fmt.Errorf("candump exited unexpectedly"))
		}
	}

	m.mu.Lock()
	status := m.statuses[session.interfaceName]
	status.Running = false
	m.statuses[session.interfaceName] = status
	m.mu.Unlock()

	_, dbErr := m.db.Exec(
		`UPDATE captures SET ended_at = ?, frame_count = ? WHERE id = ?`,
		time.Now().UTC().Format(time.RFC3339Nano),
		m.getStatusForInterface(session.interfaceName).FramesSaved,
		session.id,
	)
	if dbErr != nil {
		log.Printf("Could not finalise capture %d: %v", session.id, dbErr)
	}

	m.mu.Lock()
	if m.sessions[session.interfaceName] == session {
		delete(m.sessions, session.interfaceName)
	}
	m.mu.Unlock()
}

// The receiver does not own interface shutdown. Its supervisor keeps the
// interface available across recording and training windows.
func captureNeedsInterfaceShutdown(_ *captureSession, _ bool) bool {
	return false
}

func (m *CaptureManager) setCaptureError(interfaceName string, err error) {
	if err == nil {
		return
	}
	m.mu.Lock()
	status := m.statuses[interfaceName]
	status.Error = err.Error()
	m.statuses[interfaceName] = status
	m.mu.Unlock()
	log.Printf("CAN capture on %s: %v", interfaceName, err)
}

func (m *CaptureManager) stop() error {
	source, err := selectedCaptureSource()
	if err != nil {
		return err
	}
	return m.stopInterface(source.interfaceName)
}

func (m *CaptureManager) stopInterface(name string) error {
	session := m.activeCaptureSession(name)
	if session == nil {
		return fmt.Errorf("no capture is running on %s", name)
	}
	session.cancel()
	select {
	case <-session.done:
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("capture process on %s did not stop within five seconds", name)
	}
}

// stopAndWait is used during application shutdown. Unlike the HTTP stop
// handler, shutdown must not proceed while the capture goroutine is still
// draining candump output or finalising its database transaction.
func (m *CaptureManager) stopAndWait() error {
	m.mu.Lock()
	sessions := make([]*captureSession, 0, len(m.sessions))
	for _, session := range m.sessions {
		sessions = append(sessions, session)
	}
	m.mu.Unlock()
	for _, session := range sessions {
		session.cancel()
	}
	for _, session := range sessions {
		<-session.done
	}
	return nil
}

func (m *CaptureManager) stopAndWaitInterface(name string) error {
	session := m.activeCaptureSession(name)
	if session == nil {
		return nil
	}
	session.cancel()
	<-session.done
	return nil
}

func (m *CaptureManager) activeCaptureSession(name string) *captureSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[name]
}

// waitForSavedFrames waits until every frame already parsed by the receiver
// has been committed to SQLite. It does not pause or stop CAN reception.
func (m *CaptureManager) waitForSavedFrames(timeout time.Duration) error {
	return m.waitForSavedFramesOnInterface("", timeout)
}

func (m *CaptureManager) waitForSavedFramesOnInterface(name string, timeout time.Duration) error {
	m.mu.Lock()
	var target int64
	var running bool
	if name == "" {
		for _, status := range m.statuses {
			if m.sessionOnly { target += status.FramesQueued } else { target += status.FramesReceived }
			running = running || status.Running
		}
	} else {
		status := m.statuses[name]
		if m.sessionOnly { target = status.FramesQueued } else { target = status.FramesReceived }
		running = status.Running
	}
	m.mu.Unlock()
	if !running || target == 0 {
		return nil
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		var saved int64
		var stillRunning bool
		if name == "" {
			for _, status := range m.statuses {
				saved += status.FramesSaved
				stillRunning = stillRunning || status.Running
			}
		} else {
			status := m.statuses[name]
			saved = status.FramesSaved
			stillRunning = status.Running
		}
		m.mu.Unlock()
		if saved >= target || !stillRunning {
			return nil
		}
		select {
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for %d received CAN frames to be committed", target)
		case <-ticker.C:
		}
	}
}

func (m *CaptureManager) handleCaptureStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	writeJSON(w, http.StatusOK, m.getStatus())
}

func (m *CaptureManager) handleCaptureStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if err := m.start(); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, m.getStatus())
}

func (m *CaptureManager) handleCaptureStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if err := m.stop(); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, m.getStatus())
}

func (m *CaptureManager) handleRecentFrames(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}

	rows, err := m.db.Query(`
		SELECT id, timestamp, interface, can_id, is_extended,
		       is_remote, is_error, dlc, data
		FROM can_frames
		ORDER BY id DESC
		LIMIT 50
	`)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Database query failed"})
		return
	}
	defer rows.Close()

	frames := make([]CapturedFrame, 0)
	for rows.Next() {
		var frame CapturedFrame
		var extended, remote, errorFrame int
		var data []byte

		if err := rows.Scan(
			&frame.ID, &frame.Timestamp, &frame.Interface,
			&frame.CANID, &extended, &remote, &errorFrame,
			&frame.DLC, &data,
		); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Could not read frame"})
			return
		}

		frame.Extended = extended != 0
		frame.Remote = remote != 0
		frame.Error = errorFrame != 0
		frame.Data = strings.ToUpper(hex.EncodeToString(data))
		if frame.Extended {
			frame.CANIDHex = fmt.Sprintf("%08X", frame.CANID)
		} else {
			frame.CANIDHex = fmt.Sprintf("%03X", frame.CANID)
		}
		frames = append(frames, frame)
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{"frames": frames})
}

// hasActiveSession reports whether a capture session still exists.
// It remains true until the capture process has fully finalised.
func (m *CaptureManager) hasActiveSession() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions) > 0
}

 
// parkingReading preserves the observed raw proximity codes. Distance calibration
// and the meaning of the reverse-associated activation signature are provisional.
type parkingReading struct {
 Active bool `json:"active"`
 Raw [4]uint8 `json:"raw"`
 Stable [4]bool `json:"stable"`
}

func decodeParkingReading(f parsedCANFrame) (parkingReading, bool) {
 if f.iface != "can0" || f.canID != 0x22A || f.extended || f.remote || f.error || f.dlc != 8 || len(f.data) != 8 {
  return parkingReading{}, false
 }
 // B4 0x40 in neutral, 0xC4 during all five reverse captures.
 // Require the observed active signature rather than assuming every frame is active.
 if f.data[3] != 0xC4 { return parkingReading{}, true }
 n := uint32(f.data[5])<<16 | uint32(f.data[6])<<8 | uint32(f.data[7])
 return parkingReading{Active:true, Raw:[4]uint8{uint8(n&31),uint8(n>>5&31),uint8(n>>10&31),uint8(n>>15&31)}}, true
}

func (m *CaptureManager) freshParkingReading() (parkingReading, bool) {
 m.mu.Lock()
 defer m.mu.Unlock()
 status := m.statuses["can0"]
 if !status.Running || status.CaptureID != m.parkingCaptureID || m.parkingAt.IsZero() || time.Since(m.parkingAt) > 750*time.Millisecond { return parkingReading{}, false }
 reading:=m.parkingSample
 for i:=range reading.Raw{reading.Stable[i]=reading.Active && reading.Raw[i]>0 && !m.parkingStableSince[i].IsZero() && time.Since(m.parkingStableSince[i])>=500*time.Millisecond}
 return reading, true
}

 // Recording gates are independent of receiver lifetime. Disabling a gate
 // leaves already queued frames available to drain before closing a window.
func (m *CaptureManager) setRecording(name string, enabled bool) {
 m.mu.Lock()
 defer m.mu.Unlock()
 if m.recording == nil { m.recording = make(map[string]bool) }
 m.recording[name] = enabled
}
func (m *CaptureManager) receiveTotals() (int64, bool) {
 m.mu.Lock()
 defer m.mu.Unlock()
 var received int64
 var recording bool
 for name,status := range m.statuses {
  if status.Running { received += status.FramesReceived; recording = recording || m.recording[name] }
 }
 return received,recording
}

// Passive signal catalogue. Add validated decoders here; the Overview and API
// enumerate this same catalogue. No diagnostic requests are sent.
type liveSignalSource struct {
 Interface string `json:"interface"`
 CANID uint32 `json:"can_id"`
 Decode func(parsedCANFrame) (float64, bool) `json:"-"`
}
type liveSignalDefinition struct {
 ID string `json:"id"`
 Name string `json:"name"`
 Unit string `json:"unit"`
 Precision int `json:"precision"`
 Confidence string `json:"confidence"`
 Sources []liveSignalSource `json:"sources"`
}
type liveSignalSample struct {
 value float64
 at time.Time
 captureID int64
}
type liveSignalReading struct {
 liveSignalDefinition
 Value *float64 `json:"value"`
 Source string `json:"source,omitempty"`
 UpdatedAt string `json:"updated_at,omitempty"`
 State string `json:"state"`
}
func decodeAmbientTemperature(f parsedCANFrame) (float64, bool) {
 if f.extended || f.remote || f.error || f.dlc != 8 || len(f.data) != 8 { return 0,false }
 pos := 0
 switch {
 case f.iface=="can0" && f.canID==0x339: pos=6
 case f.iface=="can1" && f.canID==0x321: pos=5
 default: return 0,false
 }
 raw := (uint16(f.data[pos])<<8 | uint16(f.data[pos+1])) & 0x03ff
 v := float64(raw)*0.25-128
 // Reserved/implausible values must not become dashboard readings.
 return v, v>=-60 && v<=85
}
// decodeFuelSenderRaw reports the observed fuel-related byte, without
// assuming volume, percentage, resistance or a calibrated transfer function.
func decodeFuelSenderRaw(f parsedCANFrame) (float64, bool) {
 if f.extended || f.remote || f.error || f.dlc != 8 || len(f.data)!=8 {return 0,false}
 switch {
 case f.iface=="can0" && f.canID==0x264: return float64(f.data[7]),true
 case f.iface=="can1" && f.canID==0x1EA: return float64(f.data[5]),true
 default:return 0,false
 }
}
// Steering magnitude and sign independently matched the controlled stationary
// 30 December 2026 test. Scale is inferred from manually set wheel angles.
func decodeSteeringAngle(f parsedCANFrame) (float64, bool) {
 if f.extended || f.remote || f.error || f.dlc!=8 || len(f.data)!=8 {return 0,false}
 var right bool
 switch {
 case f.iface=="can0" && f.canID==0x010: right=f.data[4]&0x80!=0
 case f.iface=="can1" && f.canID==0x090: right=f.data[3]&0x01!=0
 default:return 0,false
 }
 raw:=uint16(f.data[6])<<8|uint16(f.data[7])
 if raw<0x8000 || raw==0xffff{return 0,false}
 angle:=float64(raw-0x8000)*360/8192
 if angle>1080{return 0,false}
 if !right {angle=-angle}
 return angle,true
}
var liveSignalCatalogue = []liveSignalDefinition{
 {ID:"ambient_temperature",Name:"Outside temperature",Unit:"°C",Precision:0,Confidence:"validated on recorded journey",Sources:[]liveSignalSource{
  {Interface:"can0",CANID:0x339,Decode:decodeAmbientTemperature},
  {Interface:"can1",CANID:0x321,Decode:decodeAmbientTemperature},
 }},
 {ID:"fuel_sender_raw",Name:"Fuel sender (uncalibrated)",Unit:"raw",Precision:0,Confidence:"provisional fuel-related field; scaling and units unverified",Sources:[]liveSignalSource{
  {Interface:"can0",CANID:0x264,Decode:decodeFuelSenderRaw},
  {Interface:"can1",CANID:0x1EA,Decode:decodeFuelSenderRaw},
 }},
 {ID:"current_gear",Name:"Current gear",Unit:"",Precision:0,Confidence:"provisional transmission ratio; 1–5 matched recorded driving; sixth and reverse require live validation",Sources:[]liveSignalSource{
  {Interface:"can0",CANID:0x25C},
  {Interface:"can0",CANID:0x22A},
  {Interface:"can0",CANID:0x253},
 }},
 {ID:"steering_angle",Name:"Steering wheel angle",Unit:"°",Precision:1,Confidence:"direction and magnitude validated in stationary test; scale estimated from manual angles",Sources:[]liveSignalSource{
  {Interface:"can0",CANID:0x010,Decode:decodeSteeringAngle},
  {Interface:"can1",CANID:0x090,Decode:decodeSteeringAngle},
 }},
}
func (m *CaptureManager) observeLiveSignalsLocked(f parsedCANFrame, captureID int64, now time.Time) {
 m.gear.observe(f,captureID,now)
 m.observeResearchLocked(f,captureID,now)
 for _,def := range liveSignalCatalogue {
  for _,source := range def.Sources {
   if source.Decode==nil || f.iface!=source.Interface || f.canID!=source.CANID { continue }
   if m.liveSignals==nil { m.liveSignals=make(map[string]map[string]liveSignalSample) }
   if m.liveSignals[def.ID]==nil { m.liveSignals[def.ID]=make(map[string]liveSignalSample) }
   if value,ok:=source.Decode(f); ok {
    m.liveSignals[def.ID][f.iface]=liveSignalSample{value:value,at:now,captureID:captureID}
   } else { delete(m.liveSignals[def.ID],f.iface) }
  }
 }
}
func (m *CaptureManager) liveSignalReadings(now time.Time) []liveSignalReading {
 m.mu.Lock()
 defer m.mu.Unlock()
 readings:=make([]liveSignalReading,0,len(liveSignalCatalogue))
 for _,def:=range liveSignalCatalogue {
  reading:=liveSignalReading{liveSignalDefinition:def,State:"unavailable"}
  if def.ID=="current_gear" { readings=append(readings,m.gear.reading(def,m.statuses["can0"],now));continue }
  for _,source:=range def.Sources {
   sample,ok:=m.liveSignals[def.ID][source.Interface]
   if !ok { continue }
   status:=m.statuses[source.Interface]
   if !status.Running || status.CaptureID!=sample.captureID || now.Sub(sample.at)>5*time.Second || now.Before(sample.at) {
    reading.State="stale"
    continue
   }
   value:=sample.value
   reading.Value=&value
   reading.Source=source.Interface
   reading.UpdatedAt=sample.at.UTC().Format(time.RFC3339Nano)
   reading.State="live"
   break
  }
  readings=append(readings,reading)
 }
 return append(readings,m.researchReadingsLocked(now)...)
}

type gpsPositionSample struct {
 latitude, longitude float64
 at time.Time
 captureID int64
}
func decodeGPSPosition(f parsedCANFrame)(float64,float64,bool){
 if f.iface!="can1"||f.canID!=0x465||f.extended||f.remote||f.error||f.dlc!=8||len(f.data)!=8{return 0,0,false}
 d:=f.data
 // Ford CGEA 1.2 GPS_Data_Nav_1. Motorola degrees/minutes/fraction.
 latDeg:=int(d[0])-89
 lonDeg:=int(uint16(d[4])<<1|uint16(d[5]>>7))-179
 latMin:=float64(d[1]>>2)+float64((uint16(d[2])<<8|uint16(d[3]))>>2)/10000
 lonMin:=float64((d[5]>>1)&63)+float64((uint16(d[6])<<8|uint16(d[7]))>>2)/10000
 // The observed northern/western hemisphere codes are 2/0. Reject
 // ambiguous zero-degree cases until hemisphere codes are fully validated.
 if latDeg < -90 || latDeg >90 || lonDeg < -180 || lonDeg >180 || latMin>=60 || lonMin>=60 || (uint16(d[2])<<8|uint16(d[3]))>>2>=10000 || (uint16(d[6])<<8|uint16(d[7]))>>2>=10000 || latDeg==0 || lonDeg==0{return 0,0,false}
 lat,lon:=float64(latDeg),float64(lonDeg)
 if latDeg<0{lat-=latMin/60}else{lat+=latMin/60}
 if lonDeg<0{lon-=lonMin/60}else{lon+=lonMin/60}
 if lat < -90 || lat>90 || lon < -180 || lon>180{return 0,0,false}
 return lat,lon,true
}
func(m *CaptureManager) observeGPSLocked(f parsedCANFrame,captureID int64,now time.Time){
 if f.iface!="can1"||f.extended||f.remote||f.error||f.dlc!=8||len(f.data)!=8{return}
 switch f.canID {
 case 0x466:
  m.gpsFault=f.data[0]&4!=0
  m.gpsFaultAt=now
  m.gpsFaultCaptureID=captureID
  return
 case 0x467:
  // Require the locally observed dimension code and at least three satellites.
  if f.data[0]&7==2 && f.data[0]>>3>=3 {m.gpsFixAt=now;m.gpsFixCaptureID=captureID}else{m.gpsFixAt=time.Time{}}
  return
 case 0x465:
 default:return
 }
 if lat,lon,ok:=decodeGPSPosition(f);ok{m.gpsPosition=gpsPositionSample{latitude:lat,longitude:lon,at:now,captureID:captureID}}else{m.gpsPosition=gpsPositionSample{}}
}
func(m *CaptureManager) freshGPSPosition(now time.Time)(gpsPositionSample,bool){
 m.mu.Lock();defer m.mu.Unlock()
 p:=m.gpsPosition;s:=m.statuses["can1"]
 return p,s.Running&&p.captureID==s.CaptureID&&!p.at.IsZero()&&!now.Before(p.at)&&now.Sub(p.at)<=3*time.Second && m.gpsFixCaptureID==s.CaptureID && !m.gpsFixAt.IsZero() && now.Sub(m.gpsFixAt)<=3*time.Second && m.gpsFaultCaptureID==s.CaptureID && !m.gpsFaultAt.IsZero() && now.Sub(m.gpsFaultAt)<=3*time.Second && !m.gpsFault
}
