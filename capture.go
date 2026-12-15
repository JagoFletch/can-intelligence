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
	db      *sql.DB
	mu      sync.Mutex
	session *captureSession
	status  CaptureStatus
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
		db: db,
		status: CaptureStatus{
			Interface: "None",
		},
	}
}

func (m *CaptureManager) getStatus() CaptureStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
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
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.session != nil {
		return fmt.Errorf("a capture is already running")
	}

	source, err := selectedCaptureSource()
	if err != nil {
		return fmt.Errorf("cannot select capture source: %w", err)
	}

	if !interfaceIsUp(source.interfaceName) {
		return fmt.Errorf("%s is not already UP; the capture engine will not configure interfaces", source.interfaceName)
	}

	if source.networkType == "physical" {
		if source.interfaceName != "can0" {
			return fmt.Errorf("physical capture source is not an approved HS-CAN configuration")
		}
		if !canAdapterPresent() || !canInterfacePresent() {
			return fmt.Errorf("CANable adapter or can0 interface not detected")
		}
		details := canInterfaceDetails()
		bitrate, supported := configuredCANBitrate(details)
		if !supported || !canDetailsAreSafeAtBitrate(details, bitrate) {
			return fmt.Errorf("can0 must be configured at 125000 or 500000 bit/s in verified listen-only mode")
		}
		// Record the actual interface bitrate, not the VAN mode's default.
		source.bitrate = bitrate
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)

	var bitrateValue interface{}
	if source.bitrate > 0 {
		bitrateValue = source.bitrate
	}

	_, err = m.db.Exec(`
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

	m.session = session
	m.status = CaptureStatus{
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
			m.setCaptureError(err)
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
			m.setCaptureError(err)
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
				m.setCaptureError(err)
				return false
			}
		}

		_ = stmt.Close()

		// Commit raw evidence independently of derived capture metadata.
		if err := tx.Commit(); err != nil {
			m.setCaptureError(err)
			return false
		}

		// Raw frames are the primary evidence. Commit them before updating the
		// derived factual message catalogue so a catalogue/schema problem can
		// never roll back already received CAN frames or stop raw capture.
		m.mu.Lock()
		m.status.FramesSaved += int64(len(batch))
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
				m.setCaptureError(err)
				continue
			}
			batch = append(batch, frame)
			m.mu.Lock()
			m.status.FramesReceived++
			m.status.LastFrameAt = frame.timestamp
			m.mu.Unlock()
			if len(batch) >= 100 && !flush() {
				storageFailed = true
				session.cancel()
			}
		}
	}
	if err := <-scanErrors; err != nil {
		m.setCaptureError(err)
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
			m.setCaptureError(fmt.Errorf("candump exited unexpectedly: %w", waitErr))
		} else {
			m.setCaptureError(fmt.Errorf("candump exited unexpectedly"))
		}
	}

	m.mu.Lock()
	m.status.Running = false
	m.mu.Unlock()

	_, dbErr := m.db.Exec(
		`UPDATE captures SET ended_at = ?, frame_count = ? WHERE id = ?`,
		time.Now().UTC().Format(time.RFC3339Nano),
		m.getStatus().FramesSaved,
		session.id,
	)
	if dbErr != nil {
		log.Printf("Could not finalise capture %d: %v", session.id, dbErr)
	}

	m.mu.Lock()
	if m.session == session {
		m.session = nil
	}
	m.mu.Unlock()
}

// The receiver does not own interface shutdown. Its supervisor keeps the
// interface available across recording and training windows.
func captureNeedsInterfaceShutdown(_ *captureSession, _ bool) bool {
	return false
}

func (m *CaptureManager) setCaptureError(err error) {
	if err == nil {
		return
	}
	m.mu.Lock()
	m.status.Error = err.Error()
	m.mu.Unlock()
	log.Printf("CAN capture: %v", err)
}

func (m *CaptureManager) stop() error {
	session := m.activeCaptureSession()
	if session == nil {
		return fmt.Errorf("no capture is running")
	}

	session.cancel()

	select {
	case <-session.done:
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("capture process did not stop within five seconds")
	}
}

// stopAndWait is used during application shutdown. Unlike the HTTP stop
// handler, shutdown must not proceed while the capture goroutine is still
// draining candump output or finalising its database transaction.
func (m *CaptureManager) stopAndWait() error {
	session := m.activeCaptureSession()
	if session == nil {
		return nil
	}

	session.cancel()
	<-session.done
	return nil
}

func (m *CaptureManager) activeCaptureSession() *captureSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.session
}

// waitForSavedFrames waits until every frame already parsed by the receiver
// has been committed to SQLite. It does not pause or stop CAN reception.
func (m *CaptureManager) waitForSavedFrames(timeout time.Duration) error {
	m.mu.Lock()
	target := m.status.FramesReceived
	running := m.status.Running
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
		saved := m.status.FramesSaved
		stillRunning := m.status.Running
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

	return m.session != nil
}
