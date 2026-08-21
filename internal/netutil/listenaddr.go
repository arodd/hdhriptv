package netutil

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ListenAddress describes a parsed host:port listener with bind classification.
type ListenAddress struct {
	Raw          string
	Host         string
	Port         int
	HostExplicit bool
	HostWildcard bool
	HostLoopback bool
}

// ParseListenAddress parses a port-only, :port, or host:port listener string.
func ParseListenAddress(addr string) (ListenAddress, error) {
	raw := strings.TrimSpace(addr)
	if raw == "" {
		return ListenAddress{}, errors.New("address is empty")
	}

	host, portStr, err := splitHostPort(raw)
	if err != nil {
		return ListenAddress{}, err
	}

	port, err := parsePort(portStr, raw)
	if err != nil {
		return ListenAddress{}, err
	}

	host = strings.TrimSpace(host)
	parsed := ListenAddress{
		Raw:          raw,
		Host:         host,
		Port:         port,
		HostExplicit: host != "",
	}
	if !parsed.HostExplicit {
		parsed.HostWildcard = true
		return parsed, nil
	}

	if strings.EqualFold(host, "localhost") {
		parsed.HostLoopback = true
		return parsed, nil
	}

	if ip := parseHostIP(host); ip != nil {
		parsed.HostWildcard = ip.IsUnspecified()
		parsed.HostLoopback = ip.IsLoopback()
	}

	return parsed, nil
}

// PreferredAdvertisedListenAddress returns the listener surfaced on public
// discovery endpoints, preferring the legacy listener when configured.
func PreferredAdvertisedListenAddress(primaryAddr, legacyAddr string) (ListenAddress, error) {
	if strings.TrimSpace(legacyAddr) != "" {
		return ParseListenAddress(legacyAddr)
	}
	return ParseListenAddress(primaryAddr)
}

// ExplicitAdvertisedHost returns the configured explicit host when the listener
// is not wildcard-bound.
func (a ListenAddress) ExplicitAdvertisedHost() string {
	if !a.HostExplicit || a.HostWildcard {
		return ""
	}
	return a.Host
}

// ExposesNonLoopback reports whether the listener is reachable beyond loopback.
func (a ListenAddress) ExposesNonLoopback() bool {
	if !a.HostExplicit || a.HostWildcard {
		return true
	}
	return !a.HostLoopback
}

func splitHostPort(raw string) (string, string, error) {
	if strings.HasPrefix(raw, ":") {
		return "", strings.TrimPrefix(raw, ":"), nil
	}
	if numeric, err := strconv.Atoi(raw); err == nil {
		return "", strconv.Itoa(numeric), nil
	}
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		return "", "", fmt.Errorf("split host/port %q: %w", raw, err)
	}
	return host, port, nil
}

func parsePort(portStr, raw string) (int, error) {
	port, err := strconv.Atoi(strings.TrimSpace(portStr))
	if err != nil {
		return 0, fmt.Errorf("parse port from %q: %w", raw, err)
	}
	if port <= 0 || port > 65535 {
		return 0, fmt.Errorf("port out of range in %q", raw)
	}
	return port, nil
}

func parseHostIP(host string) net.IP {
	host = strings.TrimSpace(host)
	host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	if zoneSep := strings.Index(host, "%"); zoneSep >= 0 {
		host = host[:zoneSep]
	}
	return net.ParseIP(host)
}
