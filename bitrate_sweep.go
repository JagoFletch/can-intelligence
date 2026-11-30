package main

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

var bitrateSweepRates = []int{
	50000,
	83333,
	100000,
	125000,
	250000,
	500000,
	1000000,
}

type BitrateSweepResult struct {
	Bitrate          int    `json:"bitrate"`
	FramesReceived   int64  `json:"frames_received"`
	DurationMS       int64  `json:"duration_ms"`
	InterfaceDetails string `json:"interface_details"`
	Statistics       string `json:"statistics"`
	Error            string `json:"error,omitempty"`
}

func countSweepFrames(output string, expectedInterface string) int64 {
	var count int64

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if _, err := parseCandumpLine(line, expectedInterface); err == nil {
			count++
		}
	}

	return count
}

// handleBitrateSweep runs a temporary, receive-only diagnostic sweep.
// The CAN control lock prevents other CAN operations during the test.
func (a *App) handleBitrateSweep(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "POST required",
		})
		return
	}

	canControlMutex.Lock()
	defer canControlMutex.Unlock()

	if err := requireVANMode(); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}

	if !canAdapterPresent() || !canInterfacePresent() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "CANable adapter or can0 interface is unavailable",
		})
		return
	}

	if a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Stop the active capture before running a bitrate sweep",
		})
		return
	}

	up, err := canInterfaceState()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": err.Error(),
		})
		return
	}
	if up {
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "can0 must already be DOWN; stop listening before running the sweep",
		})
		return
	}

	results, sweepErr := runBitrateSweep()

	response := map[string]interface{}{
		"results": results,
	}
	if sweepErr != nil {
		response["error"] = sweepErr.Error()
		writeJSON(w, http.StatusInternalServerError, response)
		return
	}

	writeJSON(w, http.StatusOK, response)
}

func runBitrateSweep() (results []BitrateSweepResult, returnErr error) {
	// Always attempt to leave the physical interface DOWN.
	defer func() {
		_, err := canCommand("link", "set", "can0", "down")
		if err != nil {
			returnErr = fmt.Errorf("could not confirm can0 DOWN during cleanup: %w", err)
		}
	}()

	for _, bitrate := range bitrateSweepRates {
		result := BitrateSweepResult{Bitrate: bitrate}
		started := time.Now()

		// Ensure the interface is DOWN before changing its bitrate.
		if _, err := canCommand("link", "set", "can0", "down"); err != nil {
			return results, fmt.Errorf("cannot bring can0 DOWN before %d bit/s: %w", bitrate, err)
		}

		_, err := canCommand(
			"link", "set", "can0", "type", "can",
			"bitrate", strconv.Itoa(bitrate),
			"listen-only", "on",
		)
		if err != nil {
			result.Error = fmt.Sprintf("configuration failed: %v", err)
			result.DurationMS = time.Since(started).Milliseconds()
			results = append(results, result)
			continue
		}

		result.InterfaceDetails = canInterfaceDetails()
		if !canDetailsAreSafeAtBitrate(result.InterfaceDetails, bitrate) {
			result.Error = "configured bitrate or listen-only mode could not be verified"
			result.DurationMS = time.Since(started).Milliseconds()
			results = append(results, result)
			continue
		}

		if _, err := canCommand("link", "set", "can0", "up"); err != nil {
			result.Error = fmt.Sprintf("could not bring interface UP: %v", err)
			result.DurationMS = time.Since(started).Milliseconds()
			results = append(results, result)
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		cmd := exec.CommandContext(ctx, "candump", "-L", "can0")
		output, captureErr := cmd.CombinedOutput()
		contextErr := ctx.Err()
		cancel()

		result.FramesReceived = countSweepFrames(string(output), "can0")
		result.DurationMS = time.Since(started).Milliseconds()

		// A ten-second deadline is the normal end of each listening period.
		if captureErr != nil && contextErr != context.DeadlineExceeded {
			result.Error = fmt.Sprintf("candump failed: %v", captureErr)
		}

		stats, statsErr := canCommand("-details", "-statistics", "link", "show", "can0")
		if statsErr != nil {
			result.Statistics = fmt.Sprintf("Could not read interface statistics: %v", statsErr)
		} else {
			result.Statistics = stats
		}

		if _, downErr := canCommand("link", "set", "can0", "down"); downErr != nil {
			result.Error = strings.TrimSpace(result.Error + "; could not bring interface DOWN: " + downErr.Error())
			results = append(results, result)
			return results, fmt.Errorf("could not bring can0 DOWN after testing %d bit/s: %w", bitrate, downErr)
		}

		results = append(results, result)
	}

	return results, nil
}
