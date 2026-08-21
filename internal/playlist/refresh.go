package playlist

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

const (
	primaryPlaylistSourceIDForRefresh  int64 = 1
	primaryPlaylistSourceKeyForRefresh       = "primary"
	playlistSourceItemKeyPrefix              = "ps:"
)

// Fetcher fetches and parses playlists from an external source.
type Fetcher interface {
	FetchAndParse(ctx context.Context, playlistURL string) ([]Item, error)
}

// CatalogStore persists playlist catalog items.
type CatalogStore interface {
	UpsertPlaylistItems(ctx context.Context, items []Item) error
}

// SourceCatalogStore persists playlist items for one playlist source.
type SourceCatalogStore interface {
	UpsertPlaylistItemsForSource(ctx context.Context, sourceID int64, items []Item) error
}

// Refresher coordinates fetch + persist operations.
type Refresher struct {
	fetcher Fetcher
	store   CatalogStore
	logger  *slog.Logger
}

func NewRefresher(fetcher Fetcher, store CatalogStore, logger ...*slog.Logger) *Refresher {
	activeLogger := slog.Default()
	for _, candidate := range logger {
		if candidate != nil {
			activeLogger = candidate
			break
		}
	}
	return &Refresher{fetcher: fetcher, store: store, logger: activeLogger}
}

// RefreshForSource refreshes one playlist source into source-scoped catalog storage.
func (r *Refresher) RefreshForSource(ctx context.Context, source PlaylistSource) (int, error) {
	if r.fetcher == nil || r.store == nil {
		return 0, fmt.Errorf("refresher is not fully configured")
	}

	if source.SourceID <= 0 {
		return 0, fmt.Errorf("playlist source id must be greater than zero")
	}
	playlistURL := strings.TrimSpace(source.PlaylistURL)
	if playlistURL == "" {
		return 0, fmt.Errorf("playlist source %d URL is not configured", source.SourceID)
	}

	startedAt := time.Now().UTC()
	if r.logger != nil {
		r.logger.Info(
			"playlist source refresh started",
			"playlist_source_id", source.SourceID,
			"playlist_source_name", strings.TrimSpace(source.Name),
			"playlist_source_key", strings.TrimSpace(source.SourceKey),
			"playlist_url_configured", playlistURL != "",
			"started_at", startedAt,
		)
	}

	items, err := r.fetcher.FetchAndParse(ctx, playlistURL)
	if err != nil {
		r.logSourceRefreshFinished(startedAt, source, 0, err)
		return 0, err
	}
	for i := range items {
		namespaced, namespaceErr := namespacePlaylistItemForSource(items[i], source)
		if namespaceErr != nil {
			r.logSourceRefreshFinished(startedAt, source, len(items), namespaceErr)
			return 0, namespaceErr
		}
		items[i] = namespaced
	}

	if sourceStore, ok := r.store.(SourceCatalogStore); ok {
		if err := sourceStore.UpsertPlaylistItemsForSource(ctx, source.SourceID, items); err != nil {
			r.logSourceRefreshFinished(startedAt, source, len(items), err)
			return 0, err
		}
		r.logSourceRefreshFinished(startedAt, source, len(items), nil)
		return len(items), nil
	}

	if source.SourceID != primaryPlaylistSourceIDForRefresh {
		storeErr := fmt.Errorf("source-scoped catalog store is not configured")
		r.logSourceRefreshFinished(startedAt, source, len(items), storeErr)
		return 0, storeErr
	}
	if err := r.store.UpsertPlaylistItems(ctx, items); err != nil {
		r.logSourceRefreshFinished(startedAt, source, len(items), err)
		return 0, err
	}
	r.logSourceRefreshFinished(startedAt, source, len(items), nil)
	return len(items), nil
}

func namespacePlaylistItemForSource(item Item, source PlaylistSource) (Item, error) {
	namespacedKey, err := namespacePlaylistItemKeyForSource(item.ItemKey, source)
	if err != nil {
		return Item{}, err
	}
	item.ItemKey = namespacedKey
	return item, nil
}

func namespacePlaylistItemKeyForSource(itemKey string, source PlaylistSource) (string, error) {
	itemKey = strings.TrimSpace(itemKey)
	if itemKey == "" {
		return "", fmt.Errorf("playlist item key is required")
	}

	sourceKey := strings.TrimSpace(source.SourceKey)
	if source.SourceID == primaryPlaylistSourceIDForRefresh || strings.EqualFold(sourceKey, primaryPlaylistSourceKeyForRefresh) {
		return itemKey, nil
	}
	if source.SourceID <= 0 {
		return "", fmt.Errorf("playlist source id must be greater than zero")
	}
	if sourceKey == "" {
		return "", fmt.Errorf("playlist source %d key is required for namespacing", source.SourceID)
	}

	prefix := playlistSourceItemKeyPrefix + sourceKey + ":"
	if strings.HasPrefix(itemKey, prefix) {
		return itemKey, nil
	}
	return prefix + itemKey, nil
}

func (r *Refresher) logSourceRefreshFinished(startedAt time.Time, source PlaylistSource, itemCount int, err error) {
	if r == nil || r.logger == nil {
		return
	}

	duration := time.Since(startedAt)
	if duration < 0 {
		duration = 0
	}
	fields := []any{
		"playlist_source_id", source.SourceID,
		"playlist_source_name", strings.TrimSpace(source.Name),
		"playlist_source_key", strings.TrimSpace(source.SourceKey),
		"item_count", itemCount,
		"duration", duration.String(),
	}
	if err != nil {
		fields = append(fields, "result", "error", "error", err)
		r.logger.Warn("playlist source refresh finished", fields...)
		return
	}
	fields = append(fields, "result", "success")
	r.logger.Info("playlist source refresh finished", fields...)
}
