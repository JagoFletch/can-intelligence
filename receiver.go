package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"time"
)

const (
	automaticHSCanBitrate = 500000
	receiverRetryInterval = 3 * time.Second
)

// runReceiverSupervisor owns all receive-interface lifecycles. In VAN mode,
// each physical bus has its own independent candump process and capture record.
// HOME mode continues to use only vcan0.
func (a *App) runReceiverSupervisor(ctx context.Context) {
	ticker := time.NewTicker(receiverRetryInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		mode, err := readMileageMode()
		if err != nil {
			log.Printf("Automatic CAN receiver is waiting for a verified mode: %v", err)
			_ = a.capture.stopAndWait()
			for _, name := range []string{"can0", "can1"} {
				if canInterfacePresentFor(name) {
					canControlMutex.Lock()
					if output, downErr := canCommand("link", "set", name, "down"); downErr != nil {
						log.Printf("Could not leave %s DOWN without a verified mode: %s (%v)", name, output, downErr)
					}
					canControlMutex.Unlock()
				}
			}
		} else {
			sources, sourceErr := captureSourcesForMode(mode)
			if sourceErr == nil && mode == "VAN" {
				configured, configErr := confirmedMSCANSource(a.db, sources)
				if configErr != nil {
					// Keep HS-CAN available, but fail closed on MS-CAN if its
					// persisted confirmation is unreadable or invalid.
					log.Printf("MS-CAN remains disabled because its confirmed bitrate could not be loaded: %v", configErr)
					for i := range sources { if sources[i].interfaceName == "can1" { sources[i].bitrate = 0 } }
				} else {
					sources = configured
				}
			}
			if sourceErr != nil {
				log.Printf("Automatic CAN receiver cannot select sources: %v", sourceErr)
			} else {
				desired := make(map[string]bool, len(sources))
				for _, source := range sources {
					desired[source.interfaceName] = true
				}

				// VAN mode is all-or-nothing: both labelled adapters must be
				// present on their approved USB ports before either physical bus
				// is allowed to run.
				var adapterValidationErr error
				if mode == "VAN" {
					for _, source := range sources {
						if err := verifyCANAdapterIdentity(source.interfaceName); err != nil {
							adapterValidationErr = fmt.Errorf("%s adapter identity validation failed: %w", source.interfaceName, err)
							break
						}
					}
				}
				if adapterValidationErr != nil {
					log.Printf("Physical CAN capture is disabled until both adapters are verified: %v", adapterValidationErr)
					// Do not leave the HOME-mode receiver running after switching
					// to VAN mode when the physical adapter pair is incomplete.
					_ = a.capture.stopAndWaitInterface("vcan0")
					for _, name := range []string{"can0", "can1"} {
						_ = a.capture.stopAndWaitInterface(name)
						if canInterfacePresentFor(name) {
							canControlMutex.Lock()
							_, _ = canCommand("link", "set", name, "down")
							canControlMutex.Unlock()
						}
					}
				} else {
				// Stop only networks that are no longer part of the selected mode.
				for _, name := range []string{"can0", "can1", "vcan0"} {
					if desired[name] {
						continue
					}
					if a.capture.getStatusForInterface(name).Running {
						if err := a.capture.stopAndWaitInterface(name); err != nil {
							log.Printf("Could not stop %s after mode change: %v", name, err)
						}
					}
					if name == "can0" || name == "can1" {
						canControlMutex.Lock()
						if _, err := canCommand("link", "set", name, "down"); err != nil && canInterfacePresentFor(name) {
							log.Printf("Could not leave %s DOWN after mode change: %v", name, err)
						}
						canControlMutex.Unlock()
					}
				}

				for _, source := range sources {
					if ctx.Err() != nil {
						return
					}
					status := a.capture.getStatusForInterface(source.interfaceName)
					if status.Running && !automaticSourceIsSafe(source) {
						if err := a.capture.stopAndWaitInterface(source.interfaceName); err != nil {
							log.Printf("Could not stop unsafe receiver on %s: %v", source.interfaceName, err)
						}
						if source.networkType == "physical" {
							canControlMutex.Lock()
							_, _ = canCommand("link", "set", source.interfaceName, "down")
							canControlMutex.Unlock()
						}
						status = a.capture.getStatusForInterface(source.interfaceName)
					}
					if status.Running {
                        if err:=a.capture.resumeOTARecording(source.interfaceName);err!=nil{log.Printf("OTA recording restoration: %v",err)}
						continue
					}

					// MS-CAN stays physically DOWN until its bitrate has been
					// explicitly confirmed. Never guess 125 or 500 kbit/s.
					if source.networkType == "physical" && source.bitrate == 0 {
						canControlMutex.Lock()
						if canInterfacePresentFor(source.interfaceName) {
							_, _ = canCommand("link", "set", source.interfaceName, "down")
						}
						canControlMutex.Unlock()
						log.Printf("%s bitrate has not been explicitly confirmed; interface remains DOWN", source.networkName)
						continue
					}

					canControlMutex.Lock()
					if ctx.Err() != nil {
						canControlMutex.Unlock()
						return
					}
					configErr := ensureAutomaticCaptureSource(source)
					if configErr == nil && ctx.Err() == nil {
						configErr = a.capture.startSource(source)
					}
					canControlMutex.Unlock()

					if configErr != nil {
						log.Printf("Automatic receiver on %s is waiting: %v", source.interfaceName, configErr)
					} else if a.capture.getStatusForInterface(source.interfaceName).Running {
						log.Printf("Automatic receive pipeline running on %s", source.interfaceName)
					}
				}
				}
			}
		}

		select {
		case <-ctx.Done():
			_ = a.capture.stopAndWait()
			return
		case <-ticker.C:
		}
	}
}

func readMileageMode() (string, error) {
	data, err := os.ReadFile(mileageModeFile)
	if os.IsNotExist(err) { return "VAN", nil }
	if err != nil { return "", fmt.Errorf("cannot read CAN mode: %w", err) }
	return parseCANMode(data)
}

func automaticSourceIsSafe(source captureSource) bool {
	if source.networkType == "virtual" {
		return source.interfaceName == "vcan0" && interfaceIsUp("vcan0")
	}
	if source.networkType != "physical" || source.bitrate <= 0 {
		return false
	}
	if verifyCANAdapterIdentity(source.interfaceName) != nil || !canInterfacePresentFor(source.interfaceName) || !canInterfaceUpFor(source.interfaceName) {
		return false
	}
	details, err := canInterfaceDetailsFor(source.interfaceName)
	return err == nil && canDetailsAreSafeAtBitrate(details, source.bitrate)
}

func ensureAutomaticCaptureSource(source captureSource) error {
	switch source.networkType {
	case "physical":
		if source.interfaceName != "can0" && source.interfaceName != "can1" {
			return fmt.Errorf("refusing automatic setup of unapproved physical interface %q", source.interfaceName)
		}
		if err := verifyCANAdapterIdentity(source.interfaceName); err != nil {
			if canInterfacePresentFor(source.interfaceName) {
				_, _ = canCommand("link", "set", source.interfaceName, "down")
			}
			return fmt.Errorf("physical CAN adapter identity check failed: %w", err)
		}
		if !canInterfacePresentFor(source.interfaceName) {
			return fmt.Errorf("CANable driver has not created %s", source.interfaceName)
		}
		if source.bitrate != 125000 && source.bitrate != 500000 {
			return fmt.Errorf("bitrate for %s has not been established; interface remains DOWN", source.interfaceName)
		}
		if canInterfaceUpFor(source.interfaceName) {
			details, err := canInterfaceDetailsFor(source.interfaceName)
			if err == nil && canDetailsAreSafeAtBitrate(details, source.bitrate) {
				return nil
			}
			if output, err := canCommand("link", "set", source.interfaceName, "down"); err != nil {
				return fmt.Errorf("cannot stop incorrectly configured %s: %s (%w)", source.interfaceName, output, err)
			}
		}
		if output, err := canCommand("link", "set", source.interfaceName, "down"); err != nil {
			return fmt.Errorf("cannot prepare %s for safe configuration: %s (%w)", source.interfaceName, output, err)
		}
		output, err := canCommand("link", "set", source.interfaceName, "type", "can",
			"bitrate", fmt.Sprint(source.bitrate), "listen-only", "on")
		if err != nil {
			return fmt.Errorf("cannot configure %s at %d bit/s in listen-only mode: %s (%w)", source.interfaceName, source.bitrate, output, err)
		}
		details, err := canInterfaceDetailsFor(source.interfaceName)
		if err != nil || !canDetailsAreSafeAtBitrate(details, source.bitrate) {
			_, _ = canCommand("link", "set", source.interfaceName, "down")
			return fmt.Errorf("%s listen-only configuration could not be verified; interface left DOWN", source.interfaceName)
		}
		output, err = canCommand("link", "set", source.interfaceName, "up")
		if err != nil {
			_, _ = canCommand("link", "set", source.interfaceName, "down")
			return fmt.Errorf("cannot bring %s UP: %s (%w)", source.interfaceName, output, err)
		}
		details, err = canInterfaceDetailsFor(source.interfaceName)
		if err != nil || !canDetailsAreSafeAtBitrate(details, source.bitrate) {
			_, _ = canCommand("link", "set", source.interfaceName, "down")
			return fmt.Errorf("%s listen-only protection failed verification after startup; interface left DOWN", source.interfaceName)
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
	if name != "vcan0" && name != "can0" && name != "can1" {
		return false
	}
	return interfaceIsPresent(name)
}

func interfaceIsPresent(name string) bool {
	if name != "vcan0" && name != "can0" && name != "can1" {
		return false
	}
	_, err := canCommand("-o", "link", "show", "dev", name)
	return err == nil
}
