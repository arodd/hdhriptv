package urlcanon

import "testing"

func TestCanonicalize(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		opts Options
		want string
	}{
		{
			name: "lowercases host and scheme strips default port fragment and volatile query",
			raw:  " HTTP://Example.COM:80/live/Foo.m3u8?variant=hd&token=ABC&lang=en#frag ",
			opts: Options{},
			want: "http://example.com/live/Foo.m3u8?lang=en&variant=hd",
		},
		{
			name: "sorts repeated query values deterministically",
			raw:  "https://example.com/live?lang=fr&variant=uhd&lang=en",
			opts: Options{},
			want: "https://example.com/live?lang=en&lang=fr&variant=uhd",
		},
		{
			name: "optionally strips user info",
			raw:  "https://user:pass@Example.com:443/live?auth=abc&quality=hd",
			opts: Options{StripUserInfo: true},
			want: "https://example.com/live?quality=hd",
		},
		{
			name: "require absolute rejects relative urls",
			raw:  "/live/relative.ts?token=abc",
			opts: Options{RequireAbsolute: true},
			want: "",
		},
		{
			name: "fallback raw lowercases on parse failure when requested",
			raw:  "HTTP://EXAMPLE.COM/%zz",
			opts: Options{FallbackToLowercaseRaw: true},
			want: "http://example.com/%zz",
		},
		{
			name: "preserves stable auth adjacent keys while stripping volatile variants",
			raw:  "https://example.com/live?author=alice&authority=lan&authorization_type=bearer&auth_token=abc&hmssign=rotating&session_id=123&token=xyz",
			opts: Options{},
			want: "https://example.com/live?author=alice&authority=lan&authorization_type=bearer",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := Canonicalize(tc.raw, tc.opts); got != tc.want {
				t.Fatalf("Canonicalize(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestIsVolatileQueryKey(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		key  string
		want bool
	}{
		{key: "token", want: true},
		{key: "authToken", want: true},
		{key: "session_id", want: true},
		{key: "authorization", want: true},
		{key: "hmssign", want: true},
		{key: "authorization_type", want: false},
		{key: "author", want: false},
		{key: "authority", want: false},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			if got := IsVolatileQueryKey(tc.key); got != tc.want {
				t.Fatalf("IsVolatileQueryKey(%q) = %t, want %t", tc.key, got, tc.want)
			}
		})
	}
}
