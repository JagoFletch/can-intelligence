package main

import (
	"fmt"
	"os"
	"strings"
)

const mileageModeFile = "/run/mileage-mode"

type captureSource struct {
	mode          string
	interfaceName string
	networkType   string
	networkKey    string
	networkName   string
	bitrate       int
	description   string
	adapterSerial string
	usbDevicePath string
}

func resolveCaptureSource(mode string) (captureSource, error) {
	switch strings.TrimSpace(mode) {
	case "HOME":
		return captureSource{
			mode:          "virtual",
			interfaceName: "vcan0",
			networkType:   "virtual",
			networkKey:    "virtual:vcan0",
			networkName:   "Virtual CAN software test",
			bitrate:       0,
			description:   "Virtual CAN software test",
		}, nil

	case "VAN":
		return captureSource{
			mode:          "listen-only",
			interfaceName: "can0",
			networkType:   "physical",
			networkKey:    "physical:hs-can:can0",
			networkName:   "Ford Transit HS-CAN",
			bitrate:       automaticHSCanBitrate,
			description:   "Ford Transit HS-CAN via OBD pins 6 and 14",
		}, nil

	default:
		return captureSource{}, fmt.Errorf("invalid mileage mode %q; expected HOME or VAN", mode)
	}

}

// captureSourcesForMode returns every receive network required in the selected
// operating mode. HOME deliberately remains a single local virtual bus.
func captureSourcesForMode(mode string) ([]captureSource, error) {
	switch strings.TrimSpace(mode) {
	case "HOME":
		source, err := resolveCaptureSource("HOME")
		if err != nil { return nil, err }
		return []captureSource{source}, nil
	case "VAN":
		return physicalCaptureSources(), nil
	default:
		return nil, fmt.Errorf("invalid mileage mode %q; expected HOME or VAN", mode)
	}
}

// physicalCaptureSources returns the independently identified vehicle buses.
// MS-CAN bitrate deliberately remains unset until it is measured on this van.
func physicalCaptureSources() []captureSource {
	hs, _ := resolveCaptureSource("VAN")
	hs.adapterSerial = hsCANAdapterSerial
	hs.usbDevicePath = "1-1.3"

	return []captureSource{
		hs,
		{
			mode:          "listen-only",
			interfaceName: "can1",
			networkType:   "physical",
			networkKey:    "physical:ms-can:can1",
			networkName:   "Ford Transit MS-CAN",
			bitrate:       readConfirmedMSCANBitrate(),
			description:   "Ford Transit MS-CAN via second labelled CANable adapter",
			adapterSerial: msCANAdapterSerial,
			usbDevicePath: "1-1.5",
		},
	}
}

func selectedCaptureSource() (captureSource, error) {
	data, err := os.ReadFile(mileageModeFile)
	if err != nil {
		return captureSource{}, fmt.Errorf("cannot read verified mileage mode: %w", err)
	}

	return resolveCaptureSource(string(data))
}

// requireVANMode prevents physical CAN controls being used in HOME mode.
func requireVANMode() error {
	source, err := selectedCaptureSource()
	if err != nil {
		return fmt.Errorf("cannot verify the selected network mode: %w", err)
	}

	if source.interfaceName != "can0" || source.networkType != "physical" {
		return fmt.Errorf("physical CAN controls are disabled in HOME mode")
	}

	return nil
}
