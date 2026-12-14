package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"time"
)

const (
	automaticHSCanBitrate = 125000
	receiverRetryInterval = 3 * time.Second
)

// runReceiverSupervisor owns the physical/virtual interface lifecycle.
// Raw CAN reception is independent of manually started activity sessions.
func (a *App) runReceiverSupervisor(ctx context.Context) {
	ticker := time.NewTicker(receiverRetryInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		source, sourceErr := selectedCaptureSource()
		if sourceErr != nil {
			a.capture.setCaptureError(sourceErr)
			if a.capture.hasActiveSession() {
				status := a.capture.getStatus()
				_ = a.capture.stopAndWait()
				if status.Interface == "can0" {
					_, _ = canCommand("link", "set", "can0", "down")
				}
			}
		} else {
			status := a.capture.getStatus()
			if status.Running && status.Interface != source.interfaceName {
				if err := a.capture.stopAndWait(); err != nil {
					log.Printf("Could not stop receiver after network change: %v", err)
				}
				if status.Interface == "can0" {
					if output, err := canCommand("link", "set", "can0", "down"); err != nil {
						log.Printf("Could not stop old HS-CAN interface: %s (%v)", output, err)
					}
				}
			}

			status = a.capture.getStatus()
			if status.Running && source.interfaceName == "can0" {
				details := canInterfaceDetails()
				if !canAdapterPresent() || !canInterfacePresent() || !canInterfaceUp() ||
					!canDetailsAreSafeAtBitrate(details, automaticHSCanBitrate) {
					_ = a.capture.stopAndWait()
					if status.Interface == "can0" {
						_, _ = canCommand("link", "set", "can0", "down")
					}
					status = a.capture.getStatus()
				}
			}

			if !status.Running {
				canControlMutex.Lock()
				if ctx.Err() != nil {
					canControlMutex.Unlock()
					return
				}
				configErr := ensureAutomaticCaptureSource(source)
				// Obtain the IPC odometer once per application boot before starting
				// passive capture. The acquisition routine restores listen-only mode
				// before it returns successfully.
				if configErr == nil && source.networkType == "physical" &&
					a.odometer != nil && !a.odometer.isReady() && ctx.Err() == nil {
					configErr = a.acquireOdometer(ctx)
				}
				if configErr == nil && ctx.Err() == nil {
					configErr = a.capture.start()
				}
				if ctx.Err() != nil && source.interfaceName == "can0" {
					_, _ = canCommand("link", "set", "can0", "down")
				}
				canControlMutex.Unlock()

				if errors.Is(configErr, errOdometerModeChanged) {
					log.Printf("Odometer acquisition paused because the selected network mode changed")
				} else if configErr != nil {
					a.capture.setCaptureError(configErr)
				} else if a.capture.getStatus().Running {
					log.Printf("Automatic receive pipeline running on %s", source.interfaceName)
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func ensureAutomaticCaptureSource(source captureSource) error {
	switch source.networkType {
	case "physical":
		if source.interfaceName != "can0" {
			return fmt.Errorf("refusing automatic setup of unapproved physical interface %q", source.interfaceName)
		}
		if !canAdapterPresent() {
			return fmt.Errorf("CANable V2 adapter (1d50:606f) is not connected")
		}
		if !canInterfacePresent() {
			return fmt.Errorf("CANable driver has not created can0")
		}
		if canInterfaceUp() {
			details := canInterfaceDetails()
			if canDetailsAreSafeAtBitrate(details, automaticHSCanBitrate) {
				return nil
			}
			if output, err := canCommand("link", "set", "can0", "down"); err != nil {
				return fmt.Errorf("cannot stop incorrectly configured can0: %s (%w)", output, err)
			}
		}
		if output, err := canCommand("link", "set", "can0", "down"); err != nil {
			return fmt.Errorf("cannot prepare can0 for safe configuration: %s (%w)", output, err)
		}
		output, err := canCommand("link", "set", "can0", "type", "can",
			"bitrate", fmt.Sprint(automaticHSCanBitrate), "listen-only", "on")
		if err != nil {
			return fmt.Errorf("cannot configure can0 at %d bit/s in listen-only mode: %s (%w)", automaticHSCanBitrate, output, err)
		}
		if !canDetailsAreSafeAtBitrate(canInterfaceDetails(), automaticHSCanBitrate) {
			_, _ = canCommand("link", "set", "can0", "down")
			return fmt.Errorf("can0 listen-only configuration could not be verified; interface left DOWN")
		}
		output, err = canCommand("link", "set", "can0", "up")
		if err != nil {
			_, _ = canCommand("link", "set", "can0", "down")
			return fmt.Errorf("cannot bring can0 UP: %s (%w)", output, err)
		}
		if !canDetailsAreSafeAtBitrate(canInterfaceDetails(), automaticHSCanBitrate) {
			_, _ = canCommand("link", "set", "can0", "down")
			return fmt.Errorf("can0 listen-only protection failed verification after startup; interface left DOWN")
		}
		return nil

	case "virtual":
		if source.interfaceName != "vcan0" {
			return fmt.Errorf("refusing automatic setup of unapproved virtual interface %q", source.interfaceName)
		}
		if !interfaceIsUp("vcan0") {
			if !canInterfaceNamedPresent("vcan0") {
				modprobeContext, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, _ = exec.CommandContext(modprobeContext, "modprobe", "vcan").CombinedOutput()
				cancel()
				if output, err := canCommand("link", "add", "dev", "vcan0", "type", "vcan"); err != nil {
					return fmt.Errorf("cannot create local vcan0 interface: %s (%w)", output, err)
				}
			}
			if output, err := canCommand("link", "set", "vcan0", "up"); err != nil {
				return fmt.Errorf("cannot bring vcan0 UP: %s (%w)", output, err)
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported automatic capture network type %q", source.networkType)
	}
}

func canInterfaceNamedPresent(name string) bool {
	if name != "vcan0" && name != "can0" {
		return false
	}
	return interfaceIsPresent(name)
}

func interfaceIsPresent(name string) bool {
	if name != "vcan0" && name != "can0" {
		return false
	}
	_, err := canCommand("-o", "link", "show", "dev", name)
	return err == nil
}
