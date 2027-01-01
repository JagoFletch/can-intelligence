package main

import (
 "regexp"
 "testing"
)

func TestApplicationVersion(t *testing.T) {
 if !regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`).MatchString(applicationVersion()) {
  t.Fatalf("invalid semantic version: %q", applicationVersion())
 }
 if otaStatus()["installed_version"] != applicationVersion() { t.Fatal("OTA status version mismatch") }
}
