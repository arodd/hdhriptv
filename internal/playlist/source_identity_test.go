package playlist

import "testing"

func TestCanonicalPlaylistSourceName(t *testing.T) {
	if got, want := CanonicalPlaylistSourceName("  BackUp  "), "backup"; got != want {
		t.Fatalf("CanonicalPlaylistSourceName() = %q, want %q", got, want)
	}
	if got := CanonicalPlaylistSourceName("   "); got != "" {
		t.Fatalf("CanonicalPlaylistSourceName(empty) = %q, want empty", got)
	}
}

func TestCanonicalPlaylistSourceURL(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "identity strips volatile query fragment and default port",
			raw:  "  HTTP://Example.COM:80/live/Foo.m3u8?Token=ABC&variant=hd#Frag  ",
			want: "http://example.com/live/Foo.m3u8?variant=hd",
		},
		{
			name: "identity sorts meaningful query parameters",
			raw:  "https://example.com/live/Foo.m3u8?variant=hd&lang=en",
			want: "https://example.com/live/Foo.m3u8?lang=en&variant=hd",
		},
		{
			name: "identity preserves stable auth adjacent query keys",
			raw:  "https://example.com/live/Foo.m3u8?authorization_type=bearer&author=alice&auth_token=ABC",
			want: "https://example.com/live/Foo.m3u8?author=alice&authorization_type=bearer",
		},
		{
			name: "parse fallback lowercases raw value",
			raw:  "HTTP://EXAMPLE.COM/%zz",
			want: "http://example.com/%zz",
		},
		{
			name: "empty string",
			raw:  "   ",
			want: "",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := CanonicalPlaylistSourceURL(tc.raw); got != tc.want {
				t.Fatalf("CanonicalPlaylistSourceURL(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestNormalizePlaylistSourceURL(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "stored fetch URL preserves auth query tokens",
			raw:  "  HTTP://Example.COM/live/Foo.m3u8?Token=ABC#Frag  ",
			want: "http://example.com/live/Foo.m3u8?Token=ABC#Frag",
		},
		{
			name: "parse fallback lowercases raw value",
			raw:  "HTTP://EXAMPLE.COM/%zz",
			want: "http://example.com/%zz",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizePlaylistSourceURL(tc.raw); got != tc.want {
				t.Fatalf("NormalizePlaylistSourceURL(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}
