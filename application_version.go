package main

import (
 _ "embed"
 "strings"
)

//go:embed VERSION
var embeddedApplicationVersion string

func applicationVersion() string {
 return strings.TrimSpace(embeddedApplicationVersion)
}
