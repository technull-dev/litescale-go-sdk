package protocol

import (
	"errors"
	"strings"
)

// HeaderClient tells the server what a device runs, for operators'
// dashboards: "litescale-go/0.1.0 (ios; arm64)".
const HeaderClient = "Litescale-Client"

// ClientInfo is the value of HeaderClient.
type ClientInfo struct {
	SDK      string // "litescale-go"
	Version  string // "0.1.0"
	Platform string // "ios", "android", "darwin", "linux", "windows", "web", ...
	Arch     string // "arm64", "amd64", ...
}

func (c ClientInfo) String() string {
	return c.SDK + "/" + c.Version + " (" + c.Platform + "; " + c.Arch + ")"
}

// ParseClientInfo parses a HeaderClient value.
func ParseClientInfo(s string) (ClientInfo, error) {
	head, rest, ok := strings.Cut(strings.TrimSpace(s), " (")
	if !ok || !strings.HasSuffix(rest, ")") {
		return ClientInfo{}, errors.New("protocol: malformed client info")
	}
	sdk, version, _ := strings.Cut(head, "/")
	platform, arch, _ := strings.Cut(strings.TrimSuffix(rest, ")"), ";")
	c := ClientInfo{SDK: sdk, Version: version, Platform: strings.TrimSpace(platform), Arch: strings.TrimSpace(arch)}
	if c.SDK == "" || c.Platform == "" {
		return ClientInfo{}, errors.New("protocol: malformed client info")
	}
	return c, nil
}
