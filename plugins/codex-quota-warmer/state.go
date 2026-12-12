package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const maxHistoryEntries = 100

// WarmupEvent records a single warmup attempt or skipped decision.
type WarmupEvent struct {
	ID         string    `json:"id"`
	Timestamp  time.Time `json:"timestamp"`
	Trigger    string    `json:"trigger"` // "auto" | "schedule" | "manual"
	AuthID     string    `json:"auth_id"`
	Label      string    `json:"label"`
	Model      string    `json:"model,omitempty"`
	Outcome    string    `json:"outcome"` // "warmed" | "skipped" | "failed"
	Reason     string    `json:"reason,omitempty"`
	Error      string    `json:"error,omitempty"`
	DurationMS int64     `json:"duration_ms,omitempty"`
}

type persistedState struct {
	LastWarmedAt   map[string]time.Time `json:"last_warmed_at"`
	LastFiredSlots map[string]string    `json:"last_fired_slots"`
	History        []WarmupEvent        `json:"history"`
}

type stateStore struct {
	mu             sync.Mutex
	path           string
	lastWarmedAt   map[string]time.Time
	lastFiredSlots map[string]string
	history        []WarmupEvent
}

func defaultStatePath() string {
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		return ""
	}
	return filepath.Join(base, pluginID, "state.json")
}

func newStateStore(path string) *stateStore {
	s := &stateStore{
		path:           path,
		lastWarmedAt:   make(map[string]time.Time),
		lastFiredSlots: make(map[string]string),
		history:        make([]WarmupEvent, 0, 32),
	}
	s.load()
	return s
}

func (s *stateStore) load() {
	if s.path == "" {
		return
	}
	raw, err := os.ReadFile(s.path)
	if err != nil || len(raw) == 0 {
		return
	}
	var loaded persistedState
	if err := json.Unmarshal(raw, &loaded); err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if loaded.LastWarmedAt != nil {
		s.lastWarmedAt = loaded.LastWarmedAt
	}
	if loaded.LastFiredSlots != nil {
		s.lastFiredSlots = loaded.LastFiredSlots
	}
	if len(loaded.History) > 0 {
		if len(loaded.History) > maxHistoryEntries {
			loaded.History = loaded.History[:maxHistoryEntries]
		}
		s.history = loaded.History
	}
}

func (s *stateStore) saveLocked() {
	if s.path == "" {
		return
	}
	snapshot := persistedState{
		LastWarmedAt:   s.lastWarmedAt,
		LastFiredSlots: s.lastFiredSlots,
		History:        s.history,
	}
	encoded, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, encoded, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, s.path)
}

func (s *stateStore) lastWarmed(authID string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastWarmedAt[authID]
}

func (s *stateStore) markWarmed(authID string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastWarmedAt[authID] = at
	s.saveLocked()
}

func (s *stateStore) lastWarmedSnapshot() map[string]time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]time.Time, len(s.lastWarmedAt))
	for k, v := range s.lastWarmedAt {
		out[k] = v
	}
	return out
}

func (s *stateStore) scheduleSlotFired(slotKey, dayKey string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastFiredSlots[slotKey] == dayKey
}

func (s *stateStore) markScheduleSlotFired(slotKey, dayKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastFiredSlots[slotKey] = dayKey
	// Prune stale slot keys beyond 64 entries.
	if len(s.lastFiredSlots) > 64 {
		for k, v := range s.lastFiredSlots {
			if v != dayKey {
				delete(s.lastFiredSlots, k)
			}
		}
	}
	s.saveLocked()
}

func (s *stateStore) appendEvent(ev WarmupEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Prepend newest first.
	next := make([]WarmupEvent, 0, min(len(s.history)+1, maxHistoryEntries))
	next = append(next, ev)
	limit := maxHistoryEntries - 1
	if len(s.history) < limit {
		limit = len(s.history)
	}
	next = append(next, s.history[:limit]...)
	s.history = next
	s.saveLocked()
}

func (s *stateStore) getHistory() []WarmupEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]WarmupEvent, len(s.history))
	copy(out, s.history)
	return out
}

func (s *stateStore) clearHistory() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = s.history[:0]
	s.saveLocked()
}
