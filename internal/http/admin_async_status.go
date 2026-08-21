package httpapi

import (
	"strings"
	"time"
)

const (
	asyncWorkerStatusQueued   = "queued"
	asyncWorkerStatusRunning  = "running"
	asyncWorkerStatusSuccess  = "success"
	asyncWorkerStatusError    = "error"
	asyncWorkerStatusCanceled = "canceled"
)

type asyncWorkerStatus struct {
	hasActivity   bool
	queued        bool
	running       bool
	lastStatus    string
	lastSuccessAt time.Time
	lastError     string
	lastErrorAt   time.Time
	updatedAt     time.Time
}

type asyncWorkerStatusResponse struct {
	Queued        bool   `json:"queued"`
	Running       bool   `json:"running"`
	LastStatus    string `json:"last_status,omitempty"`
	LastSuccessAt int64  `json:"last_success_at,omitempty"`
	LastError     string `json:"last_error,omitempty"`
	LastErrorAt   int64  `json:"last_error_at,omitempty"`
	UpdatedAt     int64  `json:"updated_at,omitempty"`
}

func (s *asyncWorkerStatus) markQueued(now time.Time) {
	if s == nil {
		return
	}
	now = normalizeAsyncWorkerStatusTime(now)
	s.hasActivity = true
	s.queued = true
	s.updatedAt = now
}

func (s *asyncWorkerStatus) markRunning(now time.Time) {
	if s == nil {
		return
	}
	now = normalizeAsyncWorkerStatusTime(now)
	s.hasActivity = true
	s.queued = false
	s.running = true
	s.updatedAt = now
}

func (s *asyncWorkerStatus) markSuccess(now time.Time) {
	if s == nil {
		return
	}
	now = normalizeAsyncWorkerStatusTime(now)
	s.hasActivity = true
	s.queued = false
	s.running = false
	s.lastStatus = asyncWorkerStatusSuccess
	s.lastSuccessAt = now
	s.lastError = ""
	s.lastErrorAt = time.Time{}
	s.updatedAt = now
}

func (s *asyncWorkerStatus) markError(now time.Time, err error) {
	if s == nil {
		return
	}
	now = normalizeAsyncWorkerStatusTime(now)
	s.hasActivity = true
	s.queued = false
	s.running = false
	s.lastStatus = asyncWorkerStatusError
	s.lastError = strings.TrimSpace(errorText(err))
	s.lastErrorAt = now
	s.updatedAt = now
}

func (s *asyncWorkerStatus) markCanceled(now time.Time, keepQueued bool) {
	if s == nil {
		return
	}
	now = normalizeAsyncWorkerStatusTime(now)
	s.hasActivity = true
	s.queued = keepQueued
	s.running = false
	s.lastStatus = asyncWorkerStatusCanceled
	s.lastError = ""
	s.lastErrorAt = time.Time{}
	s.updatedAt = now
}

func (s *asyncWorkerStatus) snapshot() *asyncWorkerStatusResponse {
	if s == nil || !s.hasActivity {
		return nil
	}
	return &asyncWorkerStatusResponse{
		Queued:        s.queued,
		Running:       s.running,
		LastStatus:    strings.TrimSpace(s.lastStatus),
		LastSuccessAt: asyncWorkerStatusUnix(s.lastSuccessAt),
		LastError:     strings.TrimSpace(s.lastError),
		LastErrorAt:   asyncWorkerStatusUnix(s.lastErrorAt),
		UpdatedAt:     asyncWorkerStatusUnix(s.updatedAt),
	}
}

func normalizeAsyncWorkerStatusTime(ts time.Time) time.Time {
	if ts.IsZero() {
		return time.Now().UTC()
	}
	return ts.UTC()
}

func asyncWorkerStatusUnix(ts time.Time) int64 {
	if ts.IsZero() {
		return 0
	}
	return ts.UTC().Unix()
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (h *AdminHandler) dynamicChannelSyncStatusSnapshot(channelID int64) *asyncWorkerStatusResponse {
	if h == nil || channelID <= 0 {
		return nil
	}

	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()

	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return nil
	}
	return state.status.snapshot()
}

func (h *AdminHandler) dynamicBlockSyncStatusSnapshot() *asyncWorkerStatusResponse {
	if h == nil {
		return nil
	}

	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()

	return h.dynamicBlockSyncState.status.snapshot()
}

func (h *AdminHandler) dvrLineupReloadStatusSnapshot() *asyncWorkerStatusResponse {
	if h == nil {
		return nil
	}

	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()

	return h.dvrLineupReloadState.status.snapshot()
}

func (h *AdminHandler) markDynamicChannelSyncQueued(channelID int64) {
	if h == nil || channelID <= 0 {
		return
	}
	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()
	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return
	}
	state.status.markQueued(time.Now())
}

func (h *AdminHandler) markDynamicChannelSyncRunning(channelID int64) {
	if h == nil || channelID <= 0 {
		return
	}
	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()
	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return
	}
	state.status.markRunning(time.Now())
}

func (h *AdminHandler) markDynamicChannelSyncSuccess(channelID int64) {
	if h == nil || channelID <= 0 {
		return
	}
	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()
	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return
	}
	state.status.markSuccess(time.Now())
}

func (h *AdminHandler) markDynamicChannelSyncError(channelID int64, err error) {
	if h == nil || channelID <= 0 {
		return
	}
	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()
	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return
	}
	state.status.markError(time.Now(), err)
}

func (h *AdminHandler) markDynamicChannelSyncCanceled(channelID int64, keepQueued bool) {
	if h == nil || channelID <= 0 {
		return
	}
	h.dynamicSyncMu.Lock()
	defer h.dynamicSyncMu.Unlock()
	state, ok := h.dynamicSyncStates[channelID]
	if !ok {
		return
	}
	state.status.markCanceled(time.Now(), keepQueued)
}

func (h *AdminHandler) markDynamicBlockSyncQueued() {
	if h == nil {
		return
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	h.dynamicBlockSyncState.status.markQueued(time.Now())
}

func (h *AdminHandler) markDynamicBlockSyncRunning() {
	if h == nil {
		return
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	h.dynamicBlockSyncState.status.markRunning(time.Now())
}

func (h *AdminHandler) markDynamicBlockSyncSuccess() {
	if h == nil {
		return
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	h.dynamicBlockSyncState.status.markSuccess(time.Now())
}

func (h *AdminHandler) markDynamicBlockSyncError(err error) {
	if h == nil {
		return
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	h.dynamicBlockSyncState.status.markError(time.Now(), err)
}

func (h *AdminHandler) markDynamicBlockSyncCanceled(keepQueued bool) {
	if h == nil {
		return
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	h.dynamicBlockSyncState.status.markCanceled(time.Now(), keepQueued)
}

func (h *AdminHandler) markDVRLineupReloadQueued() {
	if h == nil {
		return
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	h.dvrLineupReloadState.status.markQueued(time.Now())
}

func (h *AdminHandler) markDVRLineupReloadRunning() {
	if h == nil {
		return
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	h.dvrLineupReloadState.status.markRunning(time.Now())
}

func (h *AdminHandler) markDVRLineupReloadSuccess() {
	if h == nil {
		return
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	h.dvrLineupReloadState.status.markSuccess(time.Now())
}

func (h *AdminHandler) markDVRLineupReloadError(err error) {
	if h == nil {
		return
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	h.dvrLineupReloadState.status.markError(time.Now(), err)
}

func (h *AdminHandler) markDVRLineupReloadCanceled(keepQueued bool) {
	if h == nil {
		return
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	h.dvrLineupReloadState.status.markCanceled(time.Now(), keepQueued)
}

func (h *AdminHandler) dynamicBlockSyncHasPending() bool {
	if h == nil {
		return false
	}
	h.dynamicBlockSyncMu.Lock()
	defer h.dynamicBlockSyncMu.Unlock()
	return h.dynamicBlockSyncState.hasPending
}

func (h *AdminHandler) dvrLineupReloadHasPending() bool {
	if h == nil {
		return false
	}
	h.dvrLineupReloadMu.Lock()
	defer h.dvrLineupReloadMu.Unlock()
	return h.dvrLineupReloadState.pending
}
