package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

const (
	fordPCMRequestID  = 0x7E0
	fordPCMResponseID = 0x7E8
	fordOdometerDID   = 0xDD01
	canProtocolISOTP  = 6
	canAddressFamily  = 29
)

var errOdometerModeChanged = errors.New("network mode changed while acquiring odometer")

// OdometerState is held in memory for one application boot. A new boot performs
// one fresh PCM read; a successful reading is never polled again during that boot.
type OdometerState struct {
	mu sync.RWMutex
	ready bool
	running bool
	miles float64
	status string
	cancel context.CancelFunc
}
func NewOdometerState() *OdometerState { return &OdometerState{status:"Waiting for VAN"} }
func (o *OdometerState) snapshot() (bool,bool,float64,string) { o.mu.RLock(); defer o.mu.RUnlock(); return o.ready,o.running,o.miles,o.status }
func (o *OdometerState) begin() (context.Context,bool) {
	o.mu.Lock(); defer o.mu.Unlock(); if o.running||o.ready{return nil,false}
	ctx,cancel:=context.WithCancel(context.Background());o.cancel=cancel;o.running=true;o.status="Starting odometer read…";return ctx,true
}
func (o *OdometerState) stop() bool { o.mu.RLock();cancel,running:=o.cancel,o.running;o.mu.RUnlock();if !running||cancel==nil{return false};cancel();return true }
func (o *OdometerState) finish(err error) {
	o.mu.Lock();defer o.mu.Unlock();if o.cancel!=nil{o.cancel()};o.running=false;o.cancel=nil
	switch {case o.ready&&err!=nil:o.status="Reading acquired · receiver issue: "+err.Error();case o.ready:o.status="Reading acquired";case errors.Is(err,context.Canceled):o.status="Stopped";case err!=nil:o.status="Unavailable · "+err.Error();default:o.status="Waiting for VAN"}
}
func (o *OdometerState) isReady() bool { ready,_,_,_:=o.snapshot();return ready }
func (o *OdometerState) setStatus(status string) { o.mu.Lock();defer o.mu.Unlock();if !o.ready{o.status=status} }
func (o *OdometerState) setReading(miles float64) { o.mu.Lock();defer o.mu.Unlock();o.ready=true;o.miles=miles;o.status="Reading acquired" }

// parseFordPCMODOResponse decodes UDS ReadDataByIdentifier response 62 DD 01.
// The Ford Transit PCM returns a 24-bit big-endian value in whole kilometres.
func parseFordPCMODOResponse(payload []byte) (float64, float64, error) {
	if len(payload) >= 3 && payload[0] == 0x7f && payload[1] == 0x22 { return 0, 0, fmt.Errorf("PCM rejected ReadDataByIdentifier with NRC 0x%02X", payload[2]) }
	if len(payload) != 6 {
		return 0, 0, fmt.Errorf("PCM odometer response is wrong length: %d bytes", len(payload))
	}
	if payload[0] != 0x62 || payload[1] != byte(fordOdometerDID>>8) || payload[2] != byte(fordOdometerDID&0xff) {
		if len(payload) >= 3 && payload[0] == 0x7f && payload[1] == 0x22 {
			return 0, 0, fmt.Errorf("PCM rejected ReadDataByIdentifier with NRC 0x%02X", payload[2])
		}
		return 0, 0, fmt.Errorf("unexpected PCM UDS response % X", payload[:min(len(payload), 8)])
	}
	raw := uint32(payload[3])<<16 | uint32(payload[4])<<8 | uint32(payload[5])
	if raw == 0 || raw == 0xFFFFFF {
		return 0, 0, fmt.Errorf("PCM returned a zero odometer value")
	}
	km := float64(raw)
	miles := km * 0.621371192237334
	return km, miles, nil
}

// sockaddrCANISOTP matches Linux sockaddr_can with the ISO-TP address union.
type sockaddrCANISOTP struct {
	Family  uint16
	Pad     [2]byte
	Ifindex int32
	RxID    uint32
	TxID    uint32
}

func openFordPCMSocket() (int, error) {
	iface, err := net.InterfaceByName("can0")
	if err != nil {
		return -1, fmt.Errorf("find can0 for PCM diagnostics: %w", err)
	}
	fd, err := syscall.Socket(canAddressFamily, syscall.SOCK_DGRAM, canProtocolISOTP)
	if err != nil {
		return -1, fmt.Errorf("open Linux ISO-TP socket: %w", err)
	}
	if err := syscall.SetsockoptString(fd, 106, 1, "\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"); err != nil { _ = syscall.Close(fd); return -1, fmt.Errorf("configure ISO-TP TX padding: %w", err) }
	address := sockaddrCANISOTP{
		Family:  canAddressFamily,
		Ifindex: int32(iface.Index),
		RxID:    fordPCMResponseID,
		TxID:    fordPCMRequestID,
	}
	_, _, errno := syscall.Syscall(syscall.SYS_BIND, uintptr(fd), uintptr(unsafe.Pointer(&address)), unsafe.Sizeof(address))
	if errno != 0 {
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("bind ISO-TP socket to PCM 0x%03X/0x%03X: %w", fordPCMRequestID, fordPCMResponseID, errno)
	}
	// A missing response must not prevent shutdown or the retry loop.
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 100000}); err != nil {
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("set ISO-TP response timeout: %w", err)
	}
	return fd, nil
}

func canDetailsListenOnly(details string) bool {
	fields := strings.Fields(strings.ToLower(details))
	for _, field := range fields {
		if strings.Trim(field, "<>") == "listen-only" {
			return true
		}
	}
	return false
}

// setCANListenOnly changes only the listen-only flag and always verifies the
// resulting interface state. A failed configuration leaves can0 DOWN.
func setCANListenOnly(bitrate int, listenOnly bool) error {
	if bitrate != automaticHSCanBitrate {
		return fmt.Errorf("refusing can0 bitrate %d; HS-CAN must be %d bit/s", bitrate, automaticHSCanBitrate)
	}
	if output, err := canCommand("link", "set", "can0", "down"); err != nil {
		return fmt.Errorf("bring can0 down before changing transmit mode: %s (%w)", output, err)
	}
	flag := "off"
	if listenOnly {
		flag = "on"
	}
	output, err := canCommand("link", "set", "can0", "type", "can", "bitrate", fmt.Sprint(bitrate), "listen-only", flag)
	if err != nil {
		return fmt.Errorf("configure can0 listen-only=%s: %s (%w)", flag, output, err)
	}
	output, err = canCommand("link", "set", "can0", "up")
	if err != nil {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("bring can0 up after changing transmit mode: %s (%w)", output, err)
	}
	details := canInterfaceDetails()
	if configured, ok := configuredCANBitrate(details); !ok || configured != bitrate {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("can0 bitrate verification failed after mode change")
	}
	if canDetailsListenOnly(details) != listenOnly || !canInterfaceUp() {
		_, _ = canCommand("link", "set", "can0", "down")
		return fmt.Errorf("can0 transmit-mode verification failed; interface left DOWN")
	}
	return nil
}

// acquireOdometer sends one bounded, read-only PCM request. The caller holds
// canControlMutex and pauses passive capture before enabling CAN transmission.
func (a *App) acquireOdometer(ctx context.Context) error {
	if a.odometer == nil {
		return fmt.Errorf("odometer state is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := selectedCaptureSource()
	if err != nil {
		return err
	}
	if source.networkType != "physical" || source.interfaceName != "can0" {
		a.odometer.setStatus("Waiting for VAN")
		return errOdometerModeChanged
	}
	if !canAdapterPresent() || !canInterfacePresent() || !canInterfaceUp() {
		return fmt.Errorf("PCM odometer query requires the CANable and can0 interface")
	}
	details := canInterfaceDetails()
	bitrate, supported := configuredCANBitrate(details)
	if !supported || bitrate != automaticHSCanBitrate || !canDetailsAreSafe(details) {
		return fmt.Errorf("PCM odometer query requires can0 at %d bit/s in verified listen-only mode", automaticHSCanBitrate)
	}
	if err := setCANListenOnly(bitrate, false); err != nil {
		return err
	}
	restored := false
	restore := func() error {
		if restored {
			return nil
		}
		if err := setCANListenOnly(bitrate, true); err != nil {
			return err
		}
		restored = true
		return nil
	}
	defer func() {
		if !restored {
			if err := restore(); err != nil {
				log.Printf("CRITICAL: could not restore can0 listen-only mode after PCM query: %v", err)
			}
		}
	}()
	fd, err := openFordPCMSocket()
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := selectedCaptureSource()
	if err != nil {
		return err
	}
	if current.networkType != "physical" || current.interfaceName != "can0" {
		return errOdometerModeChanged
	}
	request := []byte{0x22, byte(fordOdometerDID >> 8), byte(fordOdometerDID & 0xff)}
	n, err := syscall.Write(fd, request)
	if err != nil {
		return fmt.Errorf("send read-only PCM odometer request: %w", err)
	}
	if n != len(request) {
		return fmt.Errorf("short ISO-TP PCM request write: %d of %d bytes", n, len(request))
	}
	response := make([]byte, 64)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := syscall.Read(fd, response)
		if readErr == nil {
			_, miles, decodeErr := parseFordPCMODOResponse(response[:n])
			if decodeErr != nil {
				return decodeErr
			}
			if err := restore(); err != nil {
				return fmt.Errorf("odometer was read but listen-only restoration failed: %w", err)
			}
			a.odometer.setReading(miles)
			log.Printf("PCM odometer acquired: %.1f miles; can0 listen-only mode restored", miles)
			return nil
		}
		if errors.Is(readErr, syscall.EAGAIN) || errors.Is(readErr, syscall.EWOULDBLOCK) || errors.Is(readErr, syscall.EINTR) {
			continue
		}
		return fmt.Errorf("read PCM odometer response: %w", readErr)
	}
}
