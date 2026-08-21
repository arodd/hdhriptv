package playlist

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func mustNewManager(t testing.TB, client *http.Client, maxResponseBytes int64) *Manager {
	t.Helper()
	manager, err := NewManager(client, maxResponseBytes)
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	return manager
}

func TestManagerParseEachMatchesParse(t *testing.T) {
	t.Parallel()

	manager := mustNewManager(t, nil, DefaultMaxResponseBytes)
	input := `#EXTM3U
#EXTINF:-1 tvg-id="cnn.us" group-title="News",CNN
http://example.com/cnn.ts
#EXTINF:-1 group-title="Sports",Sports One
http://example.com/sports.ts
`

	expected, err := manager.Parse(strings.NewReader(input))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	actual := make([]Item, 0, len(expected))
	count, err := manager.ParseEach(strings.NewReader(input), func(item Item) error {
		actual = append(actual, item)
		return nil
	})
	if err != nil {
		t.Fatalf("ParseEach() error = %v", err)
	}
	if count != len(expected) {
		t.Fatalf("ParseEach count = %d, want %d", count, len(expected))
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("ParseEach output mismatch")
	}
}

func TestManagerFetchAndParseEach(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("request method = %s, want GET", r.Method)
		}
		_, _ = w.Write([]byte(`#EXTM3U
#EXTINF:-1 group-title="News",News One
http://example.com/news-1.ts
#EXTINF:-1 group-title="News",News Two
http://example.com/news-2.ts
`))
	}))
	defer server.Close()

	manager := mustNewManager(t, server.Client(), DefaultMaxResponseBytes)
	got := make([]Item, 0, 2)
	count, err := manager.FetchAndParseEach(t.Context(), server.URL, func(item Item) error {
		got = append(got, item)
		return nil
	})
	if err != nil {
		t.Fatalf("FetchAndParseEach() error = %v", err)
	}
	if count != 2 {
		t.Fatalf("FetchAndParseEach count = %d, want 2", count)
	}
	if len(got) != 2 {
		t.Fatalf("emitted item count = %d, want 2", len(got))
	}
	if got[0].Name != "News One" || got[1].Name != "News Two" {
		t.Fatalf("unexpected names = [%q,%q]", got[0].Name, got[1].Name)
	}
}

func TestManagerFetchAndParseEachCallbackError(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`#EXTM3U
#EXTINF:-1 group-title="News",News One
http://example.com/news-1.ts
`))
	}))
	defer server.Close()

	manager := mustNewManager(t, server.Client(), DefaultMaxResponseBytes)
	wantErr := errors.New("stop")
	_, err := manager.FetchAndParseEach(t.Context(), server.URL, func(Item) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("FetchAndParseEach() error = %v, want %v", err, wantErr)
	}
}

func TestManagerFetchAndParseEachEnforcesResponseSizeLimit(t *testing.T) {
	t.Parallel()

	payload := []byte("#EXTM3U\n#EXTINF:-1 group-title=\"News\",News One\nhttp://example.com/news-1.ts\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		_, _ = w.Write(payload)
	}))
	defer server.Close()

	manager := mustNewManager(t, server.Client(), int64(len(payload)-1))
	_, err := manager.FetchAndParseEach(t.Context(), server.URL, func(Item) error { return nil })
	if !errors.Is(err, ErrPlaylistResponseTooLarge) {
		t.Fatalf("FetchAndParseEach() error = %v, want ErrPlaylistResponseTooLarge", err)
	}
}

func TestManagerFetchAndParseEachAcceptsResponseAtSizeLimit(t *testing.T) {
	t.Parallel()

	payload := []byte("#EXTM3U\n#EXTINF:-1 group-title=\"News\",News One\nhttp://example.com/news-1.ts\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer server.Close()

	manager := mustNewManager(t, server.Client(), int64(len(payload)))
	count, err := manager.FetchAndParseEach(t.Context(), server.URL, func(Item) error { return nil })
	if err != nil {
		t.Fatalf("FetchAndParseEach() error = %v", err)
	}
	if count != 1 {
		t.Fatalf("FetchAndParseEach() count = %d, want 1", count)
	}
}

func TestNewManagerUsesExplicitBoundedResponseLimit(t *testing.T) {
	t.Parallel()

	manager := mustNewManager(t, nil, DefaultMaxResponseBytes)
	if manager.maxResponseBytes != DefaultMaxResponseBytes {
		t.Fatalf("maxResponseBytes = %d, want %d", manager.maxResponseBytes, DefaultMaxResponseBytes)
	}
}

func TestNewManagerRejectsInvalidResponseLimits(t *testing.T) {
	t.Parallel()

	if _, err := NewManager(nil, MaxResponseBytes); err != nil {
		t.Fatalf("NewManager(maximum valid limit) error = %v", err)
	}
	for _, limit := range []int64{0, -1, MaxResponseBytes + 1} {
		if _, err := NewManager(nil, limit); err == nil {
			t.Fatalf("NewManager(limit=%d) error = nil, want validation failure", limit)
		}
	}
}

func TestManagerParsePreservesMeaningfulQueryVariants(t *testing.T) {
	t.Parallel()

	manager := mustNewManager(t, nil, DefaultMaxResponseBytes)
	input := `#EXTM3U
#EXTINF:-1 tvg-id="cnn.us" group-title="News",CNN HD
http://example.com/cnn.ts?variant=hd&token=abc
#EXTINF:-1 tvg-id="cnn.us" group-title="News",CNN SD
http://example.com/cnn.ts?variant=sd&token=def
`

	items, err := manager.Parse(strings.NewReader(input))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(items) = %d, want 2", len(items))
	}
	if items[0].ChannelKey != "tvg:cnn.us" || items[1].ChannelKey != "tvg:cnn.us" {
		t.Fatalf("channel keys = %q and %q, want tvg:cnn.us", items[0].ChannelKey, items[1].ChannelKey)
	}
	if items[0].ItemKey == items[1].ItemKey {
		t.Fatalf("query variants collapsed to one item_key: %q", items[0].ItemKey)
	}
}
