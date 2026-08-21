package netutil

import "testing"

func TestParseListenAddress(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		raw          string
		wantHost     string
		wantPort     int
		wantExplicit bool
		wantWildcard bool
		wantLoopback bool
		wantErr      bool
	}{
		{
			name:         "empty host wildcard",
			raw:          ":5004",
			wantPort:     5004,
			wantWildcard: true,
		},
		{
			name:         "numeric port wildcard",
			raw:          "5004",
			wantPort:     5004,
			wantWildcard: true,
		},
		{
			name:         "wildcard ipv4",
			raw:          "0.0.0.0:5004",
			wantHost:     "0.0.0.0",
			wantPort:     5004,
			wantExplicit: true,
			wantWildcard: true,
		},
		{
			name:         "loopback ipv4",
			raw:          "127.0.0.1:5004",
			wantHost:     "127.0.0.1",
			wantPort:     5004,
			wantExplicit: true,
			wantLoopback: true,
		},
		{
			name:         "loopback localhost",
			raw:          "localhost:5004",
			wantHost:     "localhost",
			wantPort:     5004,
			wantExplicit: true,
			wantLoopback: true,
		},
		{
			name:         "explicit lan ipv4",
			raw:          "192.0.2.10:5004",
			wantHost:     "192.0.2.10",
			wantPort:     5004,
			wantExplicit: true,
		},
		{
			name:         "explicit hostname",
			raw:          "hdhr.example:5004",
			wantHost:     "hdhr.example",
			wantPort:     5004,
			wantExplicit: true,
		},
		{
			name:         "ipv6 wildcard",
			raw:          "[::]:5004",
			wantHost:     "::",
			wantPort:     5004,
			wantExplicit: true,
			wantWildcard: true,
		},
		{
			name:         "ipv6 loopback",
			raw:          "[::1]:5004",
			wantHost:     "::1",
			wantPort:     5004,
			wantExplicit: true,
			wantLoopback: true,
		},
		{
			name:    "invalid",
			raw:     "invalid",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := ParseListenAddress(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseListenAddress(%q) error = nil, want non-nil", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseListenAddress(%q) error = %v, want nil", tc.raw, err)
			}
			if got.Host != tc.wantHost {
				t.Fatalf("Host = %q, want %q", got.Host, tc.wantHost)
			}
			if got.Port != tc.wantPort {
				t.Fatalf("Port = %d, want %d", got.Port, tc.wantPort)
			}
			if got.HostExplicit != tc.wantExplicit {
				t.Fatalf("HostExplicit = %v, want %v", got.HostExplicit, tc.wantExplicit)
			}
			if got.HostWildcard != tc.wantWildcard {
				t.Fatalf("HostWildcard = %v, want %v", got.HostWildcard, tc.wantWildcard)
			}
			if got.HostLoopback != tc.wantLoopback {
				t.Fatalf("HostLoopback = %v, want %v", got.HostLoopback, tc.wantLoopback)
			}
		})
	}
}

func TestListenAddressExposesNonLoopback(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		addr ListenAddress
		want bool
	}{
		{
			name: "wildcard",
			addr: ListenAddress{HostWildcard: true},
			want: true,
		},
		{
			name: "loopback",
			addr: ListenAddress{HostExplicit: true, HostLoopback: true},
			want: false,
		},
		{
			name: "explicit lan ip",
			addr: ListenAddress{HostExplicit: true},
			want: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.addr.ExposesNonLoopback(); got != tc.want {
				t.Fatalf("ExposesNonLoopback() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPreferredAdvertisedListenAddressPrefersLegacy(t *testing.T) {
	t.Parallel()

	got, err := PreferredAdvertisedListenAddress(":5004", "192.0.2.50:80")
	if err != nil {
		t.Fatalf("PreferredAdvertisedListenAddress() error = %v", err)
	}
	if got.Host != "192.0.2.50" {
		t.Fatalf("Host = %q, want 192.0.2.50", got.Host)
	}
	if got.Port != 80 {
		t.Fatalf("Port = %d, want 80", got.Port)
	}
}
