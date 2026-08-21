package urlcanon

import (
	"net"
	"net/url"
	"sort"
	"strings"
	"unicode"
)

// Options controls canonical URL normalization behavior for identity and
// uniqueness comparisons across playlist ingest, source configuration, and
// dynamic channel matching.
type Options struct {
	RequireAbsolute        bool
	StripUserInfo          bool
	FallbackToLowercaseRaw bool
}

// Canonicalize normalizes URLs for deterministic comparison.
//
// Shared behavior:
// - trims surrounding whitespace
// - lowercases scheme and host
// - removes default ports
// - strips fragments
// - strips volatile auth/session query parameters
// - sorts remaining query keys and values deterministically
func Canonicalize(raw string, opts Options) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fallbackRaw(trimmed, opts)
	}
	if strings.TrimSpace(parsed.Scheme) == "" || strings.TrimSpace(parsed.Host) == "" {
		return fallbackRaw(trimmed, opts)
	}

	parsed.Scheme = strings.ToLower(strings.TrimSpace(parsed.Scheme))
	host := canonicalHost(parsed)
	if host == "" {
		return fallbackRaw(trimmed, opts)
	}
	parsed.Host = host
	if opts.StripUserInfo {
		parsed.User = nil
	}
	parsed.Fragment = ""
	parsed.RawQuery = canonicalQuery(parsed.Query())

	return strings.TrimSpace(parsed.String())
}

func fallbackRaw(trimmed string, opts Options) string {
	if opts.RequireAbsolute {
		return ""
	}
	if opts.FallbackToLowercaseRaw {
		return strings.ToLower(trimmed)
	}
	return trimmed
}

func canonicalHost(parsed *url.URL) string {
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host == "" {
		return ""
	}

	port := strings.TrimSpace(parsed.Port())
	if port == defaultPortForScheme(strings.ToLower(strings.TrimSpace(parsed.Scheme))) {
		port = ""
	}
	if port == "" {
		if strings.Contains(host, ":") {
			return "[" + host + "]"
		}
		return host
	}
	return net.JoinHostPort(host, port)
}

func defaultPortForScheme(scheme string) string {
	switch scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	case "rtsp":
		return "554"
	}
	return ""
}

func canonicalQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}

	filtered := make(url.Values, len(values))
	for rawKey, rawValues := range values {
		key := strings.TrimSpace(rawKey)
		if key == "" || IsVolatileQueryKey(key) {
			continue
		}
		canonicalValues := make([]string, 0, len(rawValues))
		for _, rawValue := range rawValues {
			canonicalValues = append(canonicalValues, strings.TrimSpace(rawValue))
		}
		sort.Strings(canonicalValues)
		filtered[key] = canonicalValues
	}
	if len(filtered) == 0 {
		return ""
	}
	return filtered.Encode()
}

// IsVolatileQueryKey reports whether the query parameter key usually carries
// auth/session expiry noise rather than stable stream identity.
func IsVolatileQueryKey(raw string) bool {
	normalized := normalizeQueryKey(raw)
	if normalized == "" {
		return false
	}

	switch normalized {
	case "token",
		"authtoken",
		"accesstoken",
		"refreshtoken",
		"idtoken",
		"auth",
		"authorization",
		"authkey",
		"authsig",
		"authsignature",
		"signature",
		"sig",
		"expires",
		"expire",
		"exp",
		"e",
		"session",
		"sessionid",
		"sid",
		"hdnts",
		"hmssign",
		"wmsauthsign",
		"jwt":
		return true
	}

	for _, token := range queryKeyTokens(raw) {
		switch token {
		case "token",
			"auth",
			"signature",
			"sig",
			"session",
			"expires",
			"expire",
			"exp",
			"jwt",
			"hdnts":
			return true
		}
	}

	return false
}

func normalizeQueryKey(raw string) string {
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" {
		return ""
	}
	replacer := strings.NewReplacer("-", "", "_", "", ".", "")
	return replacer.Replace(raw)
}

func queryKeyTokens(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	tokens := make([]string, 0, 4)
	var current []rune
	flush := func() {
		if len(current) == 0 {
			return
		}
		tokens = append(tokens, strings.ToLower(string(current)))
		current = current[:0]
	}

	for _, r := range raw {
		if r == '-' || r == '_' || r == '.' {
			flush()
			continue
		}
		if len(current) > 0 && unicode.IsUpper(r) {
			prev := current[len(current)-1]
			if unicode.IsLower(prev) || unicode.IsDigit(prev) {
				flush()
			}
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()

	return tokens
}
