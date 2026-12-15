package main

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestParseCandumpTimestamp(t *testing.T) {
	tests := []struct {
		input   string
		want    int64
		wantErr bool
	}{
		{"1730000000", 1730000000000000000, false},
		{"1730000000.1", 1730000000100000000, false},
		{"1730000000.123456", 1730000000123456000, false},
		{"1730000000.123456789", 1730000000123456789, false},
		{"1730000000.000000", 1730000000000000000, false},
		{"", 0, true},
		{"-1", 0, true},
		{"1730000000.", 0, true},
		{"1730000000.12x", 0, true},
		{"1730000000.1234567890", 0, true},
		{"1730000000.1.2", 0, true},
		{"9223372037", 0, true},
	}

	for _, tt := range tests {
		got, err := parseCandumpTimestamp(tt.input)
		if tt.wantErr {
			if err == nil {
				t.Errorf("%q: expected error", tt.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: unexpected error: %v", tt.input, err)
			continue
		}
		if got != tt.want {
			t.Errorf("%q: got %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestParseCandumpLineTimestampPrecision(t *testing.T) {
	tests := []struct {
		line string
		want int64
	}{
		{"(1730000000.123456) vcan0 123#11223344", 1730000000123456000},
		{"(1730000000.123456789) vcan0 18FF50E5#A1B2C3D4", 1730000000123456789},
		{"(1730000000.123456) vcan0 123#R8", 1730000000123456000},
	}

	for _, tt := range tests {
		frame, err := parseCandumpLine(tt.line, "vcan0")
		if err != nil {
			t.Fatalf("%s: %v", tt.line, err)
		}
		if frame.timestampNS != tt.want {
			t.Errorf("%s: got %d, want %d", tt.line, frame.timestampNS, tt.want)
		}
	}
}

func TestParseCandumpLineRecognisesCANErrorFrames(t *testing.T) {
	frame, err := parseCandumpLine("(1730000000.123456) can0 20000004#01020304", "can0")
	if err != nil {
		t.Fatalf("parse CAN error frame: %v", err)
	}
	if !frame.error {
		t.Fatal("CAN_ERR_FLAG was not preserved")
	}
	if frame.extended {
		t.Fatal("CAN error frame must not be classified as an extended data message")
	}
	if frame.canID != 4 {
		t.Fatalf("error class identifier = 0x%X, want 0x4", frame.canID)
	}
	if len(frame.data) != 4 {
		t.Fatalf("error frame data length = %d, want 4", len(frame.data))
	}
}

func TestParseCandumpLineRejectsOutOfRangeStandardIdentifier(t *testing.T) {
	if _, err := parseCandumpLine("(1730000000.123456) can0 800#0102", "can0"); err == nil {
		t.Fatal("standard CAN identifier above 0x7FF should be rejected")
	}
}

func TestParseCandumpLineRejectsInvalidTimestamp(t *testing.T) {
	line := "(1730000000.1234567890) vcan0 123#11223344"
	if _, err := parseCandumpLine(line, "vcan0"); err == nil {
		t.Fatal("expected invalid timestamp to be rejected")
	}
}

func TestParseCandumpLineAcceptsSelectedInterfaces(t *testing.T) {
	tests := []struct {
		name      string
		line      string
		iface     string
		wantIface string
	}{
		{
			name:      "virtual CAN",
			line:      "(1730000000.123456) vcan0 123#11223344",
			iface:     "vcan0",
			wantIface: "vcan0",
		},
		{
			name:      "physical HS-CAN",
			line:      "(1730000000.123456) can0 18FF50E5#A1B2C3D4",
			iface:     "can0",
			wantIface: "can0",
		},
		{
			name:      "physical MS-CAN",
			line:      "(1730000000.123456) can1 18FF50E5#A1B2C3D4",
			iface:     "can1",
			wantIface: "can1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := parseCandumpLine(tt.line, tt.iface)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if frame.iface != tt.wantIface {
				t.Errorf("interface = %q, want %q", frame.iface, tt.wantIface)
			}
		})
	}
}

func TestParseCandumpLineRejectsWrongInterface(t *testing.T) {
	tests := []struct {
		name  string
		line  string
		iface string
	}{
		{
			name:  "physical frame when virtual expected",
			line:  "(1730000000.123456) can0 123#11223344",
			iface: "vcan0",
		},
		{
			name:  "virtual frame when physical expected",
			line:  "(1730000000.123456) vcan0 123#11223344",
			iface: "can0",
		},
		{
			name:  "unsupported interface",
			line:  "(1730000000.123456) can2 123#11223344",
			iface: "can2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseCandumpLine(tt.line, tt.iface); err == nil {
				t.Fatal("expected interface mismatch to be rejected")
			}
		})
	}
}

func TestCaptureManagerHasActiveSession(t *testing.T) {
	manager := NewCaptureManager(nil)

	if manager.hasActiveSession() {
		t.Fatal("new capture manager should not have an active session")
	}

	manager.mu.Lock()
	manager.sessions["vcan0"] = &captureSession{}
	manager.mu.Unlock()

	if !manager.hasActiveSession() {
		t.Fatal("capture manager should report an active session")
	}

	manager.mu.Lock()
	delete(manager.sessions, "vcan0")
	manager.mu.Unlock()

	if manager.hasActiveSession() {
		t.Fatal("capture manager should report no active session after finalisation")
	}
}

func TestWaitForSavedFramesWaitsForAlreadyReceivedFrames(t *testing.T) {
	manager := NewCaptureManager(nil)
	manager.mu.Lock()
	manager.statuses["vcan0"] = CaptureStatus{Running: true, FramesReceived: 10, FramesSaved: 0}
	manager.mu.Unlock()

	go func() {
		time.Sleep(30 * time.Millisecond)
		manager.mu.Lock()
		status := manager.statuses["vcan0"]
		status.FramesSaved = 10
		manager.statuses["vcan0"] = status
		manager.mu.Unlock()
	}()

	started := time.Now()
	if err := manager.waitForSavedFrames(time.Second); err != nil {
		t.Fatalf("waitForSavedFrames returned an error: %v", err)
	}
	if time.Since(started) < 20*time.Millisecond {
		t.Fatal("waitForSavedFrames returned before received frames were marked saved")
	}
}

func TestWaitForSavedFramesReturnsWhenReceiverHasStopped(t *testing.T) {
	manager := NewCaptureManager(nil)
	manager.mu.Lock()
	manager.statuses["vcan0"] = CaptureStatus{Running: false, FramesReceived: 10, FramesSaved: 0}
	manager.mu.Unlock()
	if err := manager.waitForSavedFrames(time.Second); err != nil {
		t.Fatalf("stopped receiver should not block activity session finalisation: %v", err)
	}
}

func TestCaptureManagerStopAndWaitWaitsForFinalisation(t *testing.T) {
	manager := NewCaptureManager(nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	manager.mu.Lock()
	manager.sessions["vcan0"] = &captureSession{
		ctx:    ctx,
		cancel: cancel,
		done:   done,
	}
	manager.mu.Unlock()

	result := make(chan error, 1)
	go func() {
		result <- manager.stopAndWait()
	}()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("stopAndWait did not cancel the capture process")
	}

	select {
	case err := <-result:
		t.Fatalf("stopAndWait returned before capture finalisation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(done)

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("stopAndWait returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stopAndWait did not return after capture finalisation")
	}
}

func TestCaptureManagerStopAndWaitWithoutActiveSession(t *testing.T) {
	manager := NewCaptureManager(nil)
	if err := manager.stopAndWait(); err != nil {
		t.Fatalf("stopAndWait without an active session returned an error: %v", err)
	}
}

func TestCaptureStopsWhenDatabaseCannotSaveFrames(t *testing.T) {
	db := newDatabaseHandlerTestDB(t)

	_, err := db.Exec(`
		INSERT INTO captures
			(id, started_at, interface, mode, frame_count, network_id)
		VALUES
			(2, '2026-12-02T10:00:00Z', 'vcan0', 'virtual', 0, 1)
	`)
	if err != nil {
		t.Fatalf("cannot insert capture fixture: %v", err)
	}

	_, err = db.Exec(`
		CREATE TRIGGER reject_capture_frames
		BEFORE INSERT ON can_frames
		BEGIN
			SELECT RAISE(ABORT, 'simulated storage failure');
		END
	`)
	if err != nil {
		t.Fatalf("cannot create storage-failure trigger: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cmd := exec.CommandContext(ctx, "sh", "-c",
		"i=0; while [ \"$i\" -lt 5000 ]; do printf '(1730000000.123456) vcan0 123#11223344\\n'; i=$((i+1)); done")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("cannot open command output: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("cannot start frame source: %v", err)
	}

	manager := NewCaptureManager(db)
	session := &captureSession{
		id:            2,
		networkID:     1,
		interfaceName: "vcan0",
		ctx:           ctx,
		cancel:        cancel,
		done:          make(chan struct{}),
	}
	manager.mu.Lock()
	manager.sessions["vcan0"] = session
	manager.statuses["vcan0"] = CaptureStatus{Running: true, CaptureID: 2, Interface: "vcan0"}
	manager.mu.Unlock()

	go manager.runCapture(session, cmd, stdout)

	select {
	case <-session.done:
	case <-time.After(5 * time.Second):
		t.Fatal("capture did not stop after the database rejected a frame batch")
	}

	status := manager.getStatus()
	if status.Running {
		t.Fatal("capture should no longer be running after a storage failure")
	}
	if !strings.Contains(status.Error, "simulated storage failure") {
		t.Fatalf("capture error = %q, want simulated storage failure", status.Error)
	}
	if status.FramesSaved != 0 {
		t.Fatalf("saved %d frames despite the database rejecting inserts", status.FramesSaved)
	}

	var frameCount int64
	if err := db.QueryRow("SELECT frame_count FROM captures WHERE id = 2").Scan(&frameCount); err != nil {
		t.Fatalf("cannot read final frame count: %v", err)
	}
	if frameCount != 0 {
		t.Fatalf("capture frame_count = %d, want 0", frameCount)
	}
}

func TestCaptureRetainsRawFramesWhenDerivedMetadataUpdatesFail(t *testing.T) {
	app := newActivitySessionTestApp(t)
	db := app.db
	if _, err := db.Exec(`
		CREATE TRIGGER reject_message_catalogue
		BEFORE INSERT ON can_messages
		BEGIN
			SELECT RAISE(ABORT, 'simulated catalogue failure');
		END
	`); err != nil {
		t.Fatalf("create catalogue failure trigger: %v", err)
	}
	if _, err := db.Exec(`
		CREATE TRIGGER reject_capture_counter
		BEFORE UPDATE OF frame_count ON captures
		WHEN NEW.ended_at IS NULL
		BEGIN
			SELECT RAISE(ABORT, 'simulated capture metadata failure');
		END
	`); err != nil {
		t.Fatalf("create capture metadata failure trigger: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", "printf '%s\\n' '(1730000000.123456) vcan0 123#01'")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("open frame source output: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start frame source: %v", err)
	}

	manager := app.capture
	session := &captureSession{
		id: 1, networkID: 1, interfaceName: "vcan0",
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	manager.mu.Lock()
	manager.sessions["vcan0"] = session
	manager.statuses["vcan0"] = CaptureStatus{Running: true, CaptureID: 1, Interface: "vcan0"}
	manager.mu.Unlock()

	go manager.runCapture(session, cmd, stdout)
	select {
	case <-session.done:
	case <-time.After(5 * time.Second):
		t.Fatal("capture did not finish the simulated frame source")
	}

	status := manager.getStatus()
	if status.FramesSaved != 1 {
		t.Fatalf("saved raw frames = %d, want 1", status.FramesSaved)
	}
	var rawCount, catalogueCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM can_frames WHERE id > 1`).Scan(&rawCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&catalogueCount); err != nil {
		t.Fatal(err)
	}
	if rawCount != 1 || catalogueCount != 0 {
		t.Fatalf("derived metadata failures affected raw evidence: raw frames=%d catalogue messages=%d", rawCount, catalogueCount)
	}
	var captureFrameCount int
	if err := db.QueryRow(`SELECT frame_count FROM captures WHERE id=1`).Scan(&captureFrameCount); err != nil {
		t.Fatal(err)
	}
	if captureFrameCount != 1 {
		t.Fatalf("final capture frame_count = %d, want 1", captureFrameCount)
	}
}

func TestCaptureStoresCANErrorFramesWithoutCatalogueEntry(t *testing.T) {
	app := newActivitySessionTestApp(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", "printf '%s\\n' '(1730000000.123456) vcan0 20000004#01020304'")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("open frame source output: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start frame source: %v", err)
	}
	manager := app.capture
	session := &captureSession{
		id: 1, networkID: 1, interfaceName: "vcan0",
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	manager.mu.Lock()
	manager.sessions["vcan0"] = session
	manager.statuses["vcan0"] = CaptureStatus{Running: true, CaptureID: 1, Interface: "vcan0"}
	manager.mu.Unlock()
	go manager.runCapture(session, cmd, stdout)
	select {
	case <-session.done:
	case <-time.After(5 * time.Second):
		t.Fatal("capture did not finish the simulated error-frame source")
	}

	var canID int64
	var extended, isError int
	if err := app.db.QueryRow(`SELECT can_id,is_extended,is_error FROM can_frames WHERE id>1`).Scan(&canID,&extended,&isError); err != nil {
		t.Fatal(err)
	}
	if canID != 4 || extended != 0 || isError != 1 {
		t.Fatalf("stored error frame = id 0x%X extended=%d error=%d; want id 0x4, standard, error",canID,extended,isError)
	}
	var catalogueCount int
	if err := app.db.QueryRow(`SELECT COUNT(*) FROM can_messages`).Scan(&catalogueCount); err != nil {
		t.Fatal(err)
	}
	if catalogueCount != 0 {
		t.Fatalf("CAN error frame created %d catalogue entries, want 0",catalogueCount)
	}
}

func TestCaptureDoesNotOwnInterfaceShutdown(t *testing.T) {
	for _, interfaceName := range []string{"can0", "vcan0"} {
		if captureNeedsInterfaceShutdown(&captureSession{interfaceName: interfaceName}, false) {
			t.Fatalf("capture process for %s must not shut down its interface", interfaceName)
		}
	}
}
