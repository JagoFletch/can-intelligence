package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	hsCANAdapterSerial = "207C338C363050112"
	msCANAdapterSerial = "206C37A8484550102"
)

type canAdapterExpectation struct {
	interfaceName string
	serial        string
	usbDevicePath string
}

var approvedCANAdapters = map[string]canAdapterExpectation{
	"can0": {interfaceName: "can0", serial: hsCANAdapterSerial, usbDevicePath: "1-1.3"},
	"can1": {interfaceName: "can1", serial: msCANAdapterSerial, usbDevicePath: "1-1.5"},
}

// verifyCANAdapterIdentity binds each logical CAN interface to the labelled
// adapter and physical USB port. A matching USB VID/PID alone is insufficient.
func verifyCANAdapterIdentity(interfaceName string) error {
	expected, ok := approvedCANAdapters[interfaceName]
	if !ok {
		return fmt.Errorf("unapproved CAN interface %q", interfaceName)
	}

	devicePath, err := filepath.EvalSymlinks(filepath.Join("/sys/class/net", interfaceName, "device"))
	if err != nil {
		return fmt.Errorf("%s device path is unavailable: %w", interfaceName, err)
	}

	driverPath, err := filepath.EvalSymlinks(filepath.Join(devicePath, "driver"))
	if err != nil || filepath.Base(driverPath) != "gs_usb" {
		return fmt.Errorf("%s is not using the expected gs_usb driver", interfaceName)
	}

	for current := devicePath; current != filepath.Dir(current); current = filepath.Dir(current) {
		vendor, vendorErr := readTrimmed(filepath.Join(current, "idVendor"))
		product, productErr := readTrimmed(filepath.Join(current, "idProduct"))
		if vendorErr != nil || productErr != nil || !strings.EqualFold(vendor, "1d50") || !strings.EqualFold(product, "606f") {
			continue
		}

		serial, serialErr := readTrimmed(filepath.Join(current, "serial"))
		if serialErr != nil {
			return fmt.Errorf("%s USB serial cannot be read: %w", interfaceName, serialErr)
		}
		if serial != expected.serial {
			return fmt.Errorf("%s USB serial mismatch: found %q, expected %q", interfaceName, serial, expected.serial)
		}
		if filepath.Base(current) != expected.usbDevicePath {
			return fmt.Errorf("%s is connected through USB device path %q, expected %q", interfaceName, filepath.Base(current), expected.usbDevicePath)
		}
		return nil
	}

	return fmt.Errorf("%s is not connected to an approved Candlelight 2.5 adapter", interfaceName)
}

func readTrimmed(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}
