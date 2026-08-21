package playlist

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRefresherRefreshForSourceBuffersBeforeSourceUpsert(t *testing.T) {
	t.Parallel()

	items := []Item{
		{ItemKey: "src:alpha", Name: "Alpha", Group: "News", StreamURL: "http://example.com/a.ts"},
		{ItemKey: "src:beta", Name: "Beta", Group: "News", StreamURL: "http://example.com/b.ts"},
	}
	source := PlaylistSource{
		SourceID:    2,
		SourceKey:   "a1b2c3d4",
		Name:        "Backup",
		PlaylistURL: "http://example.com/playlist.m3u",
	}
	fetcher := &fakeFetcher{items: items}
	store := &fakeStore{}

	refresher := NewRefresher(fetcher, store)
	count, err := refresher.RefreshForSource(context.Background(), source)
	if err != nil {
		t.Fatalf("RefreshForSource() error = %v", err)
	}
	if count != len(items) {
		t.Fatalf("RefreshForSource() count = %d, want %d", count, len(items))
	}
	if fetcher.calls != 1 {
		t.Fatalf("FetchAndParse calls = %d, want 1", fetcher.calls)
	}
	if store.sourceCalls != 1 {
		t.Fatalf("UpsertPlaylistItemsForSource calls = %d, want 1", store.sourceCalls)
	}
	if store.sourceID != source.SourceID {
		t.Fatalf("source_id = %d, want %d", store.sourceID, source.SourceID)
	}
	if got, want := store.seen[0].ItemKey, "ps:a1b2c3d4:src:alpha"; got != want {
		t.Fatalf("first namespaced item_key = %q, want %q", got, want)
	}
	if got, want := store.seen[1].ItemKey, "ps:a1b2c3d4:src:beta"; got != want {
		t.Fatalf("second namespaced item_key = %q, want %q", got, want)
	}
}

func TestRefresherRefreshForSourceSlowUpsertDoesNotConsumeHTTPBodyTimeout(t *testing.T) {
	t.Parallel()

	const (
		bodyReadTimeout = 50 * time.Millisecond
		upsertDelay     = 200 * time.Millisecond
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("#EXTM3U\n#EXTINF:-1,News\nhttp://example.com/news.ts\n"))
	}))
	defer server.Close()

	client := server.Client()
	client.Timeout = bodyReadTimeout
	store := &fakeStore{delay: upsertDelay}
	refresher := NewRefresher(mustNewManager(t, client, DefaultMaxResponseBytes), store)
	startedAt := time.Now()
	count, err := refresher.RefreshForSource(context.Background(), PlaylistSource{
		SourceID:    1,
		SourceKey:   "primary",
		Name:        "Primary",
		PlaylistURL: server.URL,
	})
	if err != nil {
		t.Fatalf("RefreshForSource() error after slow upsert = %v", err)
	}
	if count != 1 {
		t.Fatalf("RefreshForSource() count = %d, want 1", count)
	}
	if elapsed := time.Since(startedAt); elapsed < upsertDelay {
		t.Fatalf("RefreshForSource() duration = %s, want at least slow upsert delay %s", elapsed, upsertDelay)
	}
	if store.sourceCalls != 1 {
		t.Fatalf("UpsertPlaylistItemsForSource calls = %d, want 1", store.sourceCalls)
	}
}

func TestRefresherRefreshForSourcePrimaryPreservesLegacyItemKeys(t *testing.T) {
	t.Parallel()

	items := []Item{
		{ItemKey: "src:legacy", Name: "Legacy", Group: "News", StreamURL: "http://example.com/legacy.ts"},
	}
	source := PlaylistSource{
		SourceID:    1,
		SourceKey:   "primary",
		Name:        "Primary",
		PlaylistURL: "http://example.com/playlist.m3u",
	}
	fetcher := &fakeFetcher{items: items}
	store := &fakeStore{}

	refresher := NewRefresher(fetcher, store)
	count, err := refresher.RefreshForSource(context.Background(), source)
	if err != nil {
		t.Fatalf("RefreshForSource() error = %v", err)
	}
	if count != len(items) {
		t.Fatalf("RefreshForSource() count = %d, want %d", count, len(items))
	}
	if len(store.seen) != 1 {
		t.Fatalf("stored item count = %d, want 1", len(store.seen))
	}
	if got, want := store.seen[0].ItemKey, "src:legacy"; got != want {
		t.Fatalf("stored primary item_key = %q, want %q", got, want)
	}
}

func TestRefresherRefreshForSourceRejectsMissingSourceKey(t *testing.T) {
	t.Parallel()

	refresher := NewRefresher(
		&fakeFetcher{items: []Item{{ItemKey: "src:legacy", StreamURL: "http://example.com/legacy.ts"}}},
		&fakeStore{},
	)
	_, err := refresher.RefreshForSource(context.Background(), PlaylistSource{
		SourceID:    2,
		SourceKey:   "",
		Name:        "Backup",
		PlaylistURL: "http://example.com/playlist.m3u",
	})
	if err == nil || !strings.Contains(err.Error(), "key is required") {
		t.Fatalf("RefreshForSource() error = %v, want missing source key validation", err)
	}
}

type fakeFetcher struct {
	items []Item
	err   error
	calls int
}

func (f *fakeFetcher) FetchAndParse(context.Context, string) ([]Item, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return append([]Item(nil), f.items...), nil
}

type fakeStore struct {
	err   error
	calls int
	seen  []Item
	delay time.Duration

	sourceCalls int
	sourceID    int64
}

func (s *fakeStore) UpsertPlaylistItems(_ context.Context, items []Item) error {
	s.calls++
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	if s.err != nil {
		return s.err
	}
	s.seen = append(s.seen[:0], items...)
	return nil
}

func (s *fakeStore) UpsertPlaylistItemsForSource(_ context.Context, sourceID int64, items []Item) error {
	s.sourceCalls++
	s.sourceID = sourceID
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	if s.err != nil {
		return s.err
	}
	s.seen = append(s.seen[:0], items...)
	return nil
}
