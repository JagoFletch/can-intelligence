package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"time"
)

const (
	msCANProbeInterface = "can1"
	msCANProbeDuration  = 3 * time.Second
	msCANMinimumFrames  = 5
)

type bitrateProbeResult struct {
	Bitrate       int    `json:"bitrate"`
	ValidFrames   int    `json:"valid_frames"`
	DurationMS    int64  `json:"duration_ms"`
	Status        string `json:"status"`
	Error         string `json:"error,omitempty"`
}

type bitrateDiscoveryResult struct {
	Interface          string              `json:"interface"`
	Network            string              `json:"network"`
	DetectedBitrate    int                 `json:"detected_bitrate"`
	Recommendation    string              `json:"recommendation"`
	Probes             []bitrateProbeResult `json:"probes"`
	InterfaceLeftDown  bool                `json:"interface_left_down"`
	Transmission       string              `json:"transmission"`
}

func (a *App) handleMSCANBitrateDiscovery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}

	// Serialise all physical CAN configuration with the receiver supervisor
	// and any diagnostic operation. The probe itself never transmits.
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	mode, err := readMileageMode()
	if err != nil || mode != "VAN" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN bitrate discovery is only available in verified VAN mode"})
		return
	}
	for _, name := range []string{"can0", msCANProbeInterface} {
		if err := verifyCANAdapterIdentity(name); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("%s adapter identity check failed: %v", name, err)})
			return
		}
	}
	if !canInterfacePresentFor(msCANProbeInterface) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The verified MS-CAN adapter has no can1 interface"})
		return
	}
	if a.capture.getStatusForInterface(msCANProbeInterface).Running {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN capture is already running; stop it before bitrate discovery"})
		return
	}
	up, stateErr := canInterfaceStateFor(msCANProbeInterface)
	if stateErr != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": stateErr.Error()})
		return
	}
	if up {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "can1 is unexpectedly UP. Discovery will not interrupt an interface that another process may be using"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	result := bitrateDiscoveryResult{
		Interface:         msCANProbeInterface,
		Network:           "MS-CAN",
		Recommendation:    "No bitrate has been applied. Review the passive results before enabling MS-CAN capture.",
		Transmission:      "None — listen-only reception; no CAN or diagnostic frames are transmitted.",
		InterfaceLeftDown: true,
		Probes:            make([]bitrateProbeResult, 0, 2),
	}

	probeFailed := false
	for _, bitrate := range []int{125000, 500000} {
		if ctx.Err() != nil {
			break
		}
		probe, probeErr := runPassiveBitrateProbe(ctx, msCANProbeInterface, bitrate, msCANProbeDuration)
		result.Probes = append(result.Probes, probe)
		if probeErr != nil {
			// A failed configuration is not evidence for either rate. Stop
			// rather than trying another rate on an uncertain interface.
			probeFailed = true
			result.Recommendation = "Discovery stopped after an interface or probe error. MS-CAN remains disabled."
			break
		}
	}

	if !probeFailed && ctx.Err() == nil {
		result.DetectedBitrate, result.Recommendation = assessPassiveBitrateProbes(result.Probes, msCANMinimumFrames)
	} else if !probeFailed {
		result.Recommendation = "Discovery was interrupted before both rates could be tested. No bitrate has been established."
	}
	// Every probe has a deferred DOWN operation. Verify the final state
	// explicitly before reporting a successful discovery result.
	up, stateErr = canInterfaceStateFor(msCANProbeInterface)
	if stateErr != nil || up {
		result.InterfaceLeftDown = false
		result.DetectedBitrate = 0
		result.Recommendation = "Could not verify can1 is DOWN. Do not enable MS-CAN; inspect the interface before continuing."
		writeJSON(w, http.StatusInternalServerError, result)
		return
	}
	if result.DetectedBitrate > 0 {
		if err := saveMSCANBitrateCandidate(result.DetectedBitrate); err != nil {
			result.DetectedBitrate = 0
			result.Recommendation = "A candidate was detected but could not be saved for confirmation: " + err.Error()
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *App) handleMSCANBitrateConfirm(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var request struct {
		Bitrate int `json:"bitrate"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A valid bitrate confirmation is required"})
		return
	}
	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	mode, err := readMileageMode()
	if err != nil || mode != "VAN" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN can only be configured in verified VAN mode"})
		return
	}
	for _, name := range []string{"can0", "can1"} {
		if err := verifyCANAdapterIdentity(name); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("%s adapter identity check failed: %v", name, err)})
			return
		}
	}
	if a.capture.getStatusForInterface("can1").Running {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "MS-CAN receiver is already running"})
		return
	}
	up, err := canInterfaceStateFor("can1")
	if err != nil || up {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "can1 must be verified DOWN before confirming its bitrate"})
		return
	}
	if err := confirmMSCANBitrate(request.Bitrate); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "interface": "can1", "bitrate": request.Bitrate,
		"status": "confirmed", "message": "MS-CAN bitrate saved. The automatic receiver will configure can1 in listen-only mode.",
	})
}

func runPassiveBitrateProbe(parent context.Context, interfaceName string, bitrate int, duration time.Duration) (result bitrateProbeResult, err error) {
	result.Bitrate = bitrate
	result.Status = "not_run"
	if interfaceName != "can1" || (bitrate != 125000 && bitrate != 500000) {
		return result, fmt.Errorf("unapproved passive bitrate probe target")
	}
	if duration <= 0 || duration > 5*time.Second {
		return result, fmt.Errorf("probe duration is outside the permitted range")
	}

	leaveDown := func() error {
		output, downErr := canCommand("link", "set", interfaceName, "down")
		if downErr != nil {
			return fmt.Errorf("cannot leave %s DOWN: %s (%w)", interfaceName, output, downErr)
		}
		return nil
	}
	if err := leaveDown(); err != nil {
		result.Status, result.Error = "configuration_error", err.Error()
		return result, err
	}
	defer func() {
		if downErr := leaveDown(); downErr != nil {
			result.Status = "shutdown_error"
			result.Error = downErr.Error()
			if err == nil {
				err = downErr
			}
		}
	}()

	output, err := canCommand("link", "set", interfaceName, "type", "can", "bitrate", fmt.Sprint(bitrate), "listen-only", "on")
	if err != nil {
		result.Status, result.Error = "configuration_error", fmt.Sprintf("%s (%v)", output, err)
		return result, fmt.Errorf("cannot configure %s at %d bit/s in listen-only mode: %s (%w)", interfaceName, bitrate, output, err)
	}
	details, err := canInterfaceDetailsFor(interfaceName)
	if err != nil || !canDetailsAreSafeAtBitrate(details, bitrate) {
		result.Status = "configuration_error"
		result.Error = "listen-only configuration could not be verified while DOWN"
		return result, fmt.Errorf("%s", result.Error)
	}
	output, err = canCommand("link", "set", interfaceName, "up")
	if err != nil {
		result.Status, result.Error = "configuration_error", fmt.Sprintf("%s (%v)", output, err)
		return result, fmt.Errorf("cannot bring %s UP for passive probe: %s (%w)", interfaceName, output, err)
	}
	details, err = canInterfaceDetailsFor(interfaceName)
	if err != nil || !canDetailsAreSafeAtBitrate(details, bitrate) {
		result.Status = "configuration_error"
		result.Error = "listen-only configuration failed verification after interface startup"
		return result, fmt.Errorf("%s", result.Error)
	}

	started := time.Now()
	result.ValidFrames, err = countValidCandumpFrames(parent, interfaceName, duration)
	result.DurationMS = time.Since(started).Milliseconds()
	if err != nil {
		result.Status, result.Error = "probe_error", err.Error()
		return result, err
	}
	result.Status = "insufficient_traffic"
	if result.ValidFrames >= msCANMinimumFrames {
		result.Status = "valid_traffic"
	}
	return result, nil
}

func countValidCandumpFrames(parent context.Context, interfaceName string, duration time.Duration) (int, error) {
	if interfaceName != "can1" {
		return 0, fmt.Errorf("passive bitrate discovery is restricted to can1")
	}
	ctx, cancel := context.WithTimeout(parent, duration)
	defer cancel()

	cmd := exec.CommandContext(ctx, "candump", "-L", interfaceName)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, fmt.Errorf("cannot open passive candump output: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("cannot start passive candump: %w", err)
	}

	validFrames := 0
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 4096), 65536)
	for scanner.Scan() {
		if _, parseErr := parseCandumpLine(scanner.Text(), interfaceName); parseErr == nil {
			validFrames++
		}
	}
	scanErr := scanner.Err()
	waitErr := cmd.Wait()
	if scanErr != nil {
		return validFrames, fmt.Errorf("cannot read passive CAN frames: %w", scanErr)
	}
	if ctx.Err() != nil && parent.Err() == nil {
		// The expected probe-duration deadline stops candump without sending
		// anything on the bus.
		return validFrames, nil
	}
	if parent.Err() != nil {
		return validFrames, parent.Err()
	}
	if waitErr != nil {
		return validFrames, fmt.Errorf("passive candump exited unexpectedly: %w", waitErr)
	}
	return validFrames, nil
}

func assessPassiveBitrateProbes(probes []bitrateProbeResult, minimumFrames int) (int, string) {
	if minimumFrames < 1 {
		minimumFrames = 1
	}
	if len(probes) != 2 {
		return 0, "Both 125,000 and 500,000 bit/s must be tested successfully before a bitrate can be established."
	}
	byRate := make(map[int]bitrateProbeResult, 2)
	for _, probe := range probes {
		if probe.Bitrate != 125000 && probe.Bitrate != 500000 {
			return 0, "The probe results do not contain the two approved candidate rates."
		}
		if _, duplicate := byRate[probe.Bitrate]; duplicate || probe.Error != "" {
			return 0, "A probe failed or was duplicated. Keep MS-CAN disabled and repeat discovery."
		}
		byRate[probe.Bitrate] = probe
	}
	low, lowOK := byRate[125000]
	high, highOK := byRate[500000]
	if !lowOK || !highOK {
		return 0, "Both 125,000 and 500,000 bit/s must be tested successfully before a bitrate can be established."
	}
	lowValid := low.ValidFrames >= minimumFrames
	highValid := high.ValidFrames >= minimumFrames
	switch {
	case lowValid && highValid:
		return 0, "Both rates produced sufficient valid frames. Result is ambiguous; do not enable MS-CAN."
	case lowValid:
		return 125000, "Passive traffic supports 125,000 bit/s. This is a candidate only; it has not been saved or applied."
	case highValid:
		return 500000, "Passive traffic supports 500,000 bit/s. This is a candidate only; it has not been saved or applied."
	default:
		return 0, "Neither rate produced enough valid frames to establish a bitrate. Keep MS-CAN disabled and repeat with the vehicle awake and stationary."
	}
}
