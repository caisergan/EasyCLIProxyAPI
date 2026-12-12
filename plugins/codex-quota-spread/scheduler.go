package main

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const (
	queueCapacity           = 256
	maxCacheEntries         = 1024
	maxSessionBindings      = 4096
	maxAnonLeaseAccounts    = 1024
	maxAnonLeasesPerAccount = 1024
	maxResetRetryBackoff    = 10 * time.Second
	scoreEpsilon            = 1e-9
)

type cacheEntry struct {
	quota
	Attempt time.Time
}

type sessionBinding struct {
	AuthID    string
	ExpiresAt time.Time
}

type hostCall func(method string, request any, result any) error

type engine struct {
	mu          sync.Mutex
	cfg         config
	cache       map[string]cacheEntry
	pending     map[string]bool
	sessions    map[string]sessionBinding
	anonLeases  map[string][]time.Time
	lastPickSeq map[string]uint64
	pickSeq     uint64
	queue       chan string
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	call       hostCall
	now        func() time.Time
}

func newEngine(cfg config, call hostCall) *engine {
	ctx, cancel := context.WithCancel(context.Background())
	worker := &engine{
		cfg:        cfg,
		cache:      make(map[string]cacheEntry),
		pending:    make(map[string]bool),
		sessions:    make(map[string]sessionBinding),
		anonLeases:  make(map[string][]time.Time),
		lastPickSeq: make(map[string]uint64),
		queue:       make(chan string, queueCapacity),
		ctx:        ctx,
		cancel:     cancel,
		done:       make(chan struct{}),
		call:       call,
		now:        time.Now,
	}
	workers := cfg.RefreshWorkers
	if workers < 1 {
		workers = 1
	}
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			worker.runWorker()
		}()
	}
	go func() {
		wg.Wait()
		close(worker.done)
	}()
	return worker
}

func (e *engine) stop() {
	e.cancel()
	<-e.done
}

func (e *engine) runWorker() {
	for {
		select {
		case <-e.ctx.Done():
			return
		case id := <-e.queue:
			if e.ctx.Err() != nil {
				return
			}
			reqCtx, cancel := context.WithTimeout(e.ctx, time.Duration(e.cfg.TimeoutSeconds)*time.Second)
			result := fetchQuota(reqCtx, e.call, id, e.now())
			cancel()

			e.mu.Lock()
			if e.ctx.Err() == nil {
				e.storeCacheLocked(id, cacheEntry{quota: result, Attempt: e.now()})
			}
			delete(e.pending, id)
			e.mu.Unlock()
		}
	}
}

func (e *engine) storeCacheLocked(id string, entry cacheEntry) {
	if _, exists := e.cache[id]; !exists && len(e.cache) >= maxCacheEntries {
		var victimID string
		var victimAttempt time.Time
		first := true
		for key, existing := range e.cache {
			if first || existing.Attempt.Before(victimAttempt) || (existing.Attempt.Equal(victimAttempt) && key < victimID) {
				victimID = key
				victimAttempt = existing.Attempt
				first = false
			}
		}
		if !first {
			delete(e.cache, victimID)
		}
	}
	e.cache[id] = entry
}

func (e *engine) isQuotaFreshLocked(entry cacheEntry, now time.Time) bool {
	if !entry.Valid {
		return false
	}
	if now.Before(entry.Observed) {
		return false
	}
	if now.Sub(entry.Observed) > time.Duration(e.cfg.FreshnessSeconds)*time.Second {
		return false
	}
	if !entry.EarliestReset.IsZero() && !entry.EarliestReset.After(now) {
		return false
	}
	return true
}

func (e *engine) needsRefreshLocked(entry cacheEntry, now time.Time) bool {
	if entry.Attempt.IsZero() || now.Before(entry.Attempt) {
		return true
	}
	refreshInterval := time.Duration(e.cfg.RefreshSeconds) * time.Second
	if now.Sub(entry.Attempt) >= refreshInterval {
		return true
	}
	// If a previously valid window reset timestamp has now elapsed, re-fetch
	// promptly with a short retry backoff so clock skew cannot cause a loop.
	if entry.Valid && !entry.EarliestReset.IsZero() && !entry.EarliestReset.After(now) {
		backoff := min(refreshInterval, maxResetRetryBackoff)
		return now.Sub(entry.Attempt) >= backoff
	}
	return false
}

func (e *engine) enqueueRefreshLocked(id string, now time.Time) {
	if e.pending[id] {
		return
	}
	entry := e.cache[id]
	if !e.needsRefreshLocked(entry, now) {
		return
	}
	select {
	case e.queue <- id:
		e.pending[id] = true
	default:
	}
}

func (e *engine) pruneExpiredSessionsLocked(now time.Time) {
	for key, binding := range e.sessions {
		if !now.Before(binding.ExpiresAt) {
			delete(e.sessions, key)
		}
	}
}

func (e *engine) pruneExpiredAnonLeasesLocked(now time.Time) {
	for id, leases := range e.anonLeases {
		kept := leases[:0]
		for _, exp := range leases {
			if now.Before(exp) {
				kept = append(kept, exp)
			}
		}
		if len(kept) == 0 {
			delete(e.anonLeases, id)
		} else {
			e.anonLeases[id] = kept
		}
	}
}

func (e *engine) setSessionBindingLocked(sessionKey, authID string, expiresAt, now time.Time) {
	if _, exists := e.sessions[sessionKey]; !exists && len(e.sessions) >= maxSessionBindings {
		e.pruneExpiredSessionsLocked(now)
		if len(e.sessions) >= maxSessionBindings {
			var victimKey string
			var victimExp time.Time
			first := true
			for key, b := range e.sessions {
				if first || b.ExpiresAt.Before(victimExp) || (b.ExpiresAt.Equal(victimExp) && key < victimKey) {
					victimKey = key
					victimExp = b.ExpiresAt
					first = false
				}
			}
			if !first {
				delete(e.sessions, victimKey)
			}
		}
	}
	e.sessions[sessionKey] = sessionBinding{AuthID: authID, ExpiresAt: expiresAt}
}

func (e *engine) addAnonLeaseLocked(authID string, expiresAt, now time.Time) {
	if _, exists := e.anonLeases[authID]; !exists && len(e.anonLeases) >= maxAnonLeaseAccounts {
		e.pruneExpiredAnonLeasesLocked(now)
		if len(e.anonLeases) >= maxAnonLeaseAccounts {
			var victimID string
			var victimNewest time.Time
			first := true
			for id, leases := range e.anonLeases {
				newest := leases[len(leases)-1]
				if first || newest.Before(victimNewest) || (newest.Equal(victimNewest) && id < victimID) {
					victimID = id
					victimNewest = newest
					first = false
				}
			}
			if !first {
				delete(e.anonLeases, victimID)
			}
		}
	}
	leases := e.anonLeases[authID]
	if len(leases) >= maxAnonLeasesPerAccount {
		copy(leases, leases[1:])
		leases[len(leases)-1] = expiresAt
	} else {
		leases = append(leases, expiresAt)
	}
	e.anonLeases[authID] = leases
}

func (e *engine) recordPickLocked(authID string) {
	e.pickSeq++
	if _, exists := e.lastPickSeq[authID]; !exists && len(e.lastPickSeq) >= maxCacheEntries {
		var victimID string
		var victimSeq uint64
		first := true
		for id, seq := range e.lastPickSeq {
			if first || seq < victimSeq || (seq == victimSeq && id < victimID) {
				victimID = id
				victimSeq = seq
				first = false
			}
		}
		if !first {
			delete(e.lastPickSeq, victimID)
		}
	}
	e.lastPickSeq[authID] = e.pickSeq
}

func (e *engine) activeLeaseCountsLocked(now time.Time) map[string]int {
	counts := make(map[string]int)
	for key, binding := range e.sessions {
		if !now.Before(binding.ExpiresAt) {
			delete(e.sessions, key)
			continue
		}
		counts[binding.AuthID]++
	}
	for id, leases := range e.anonLeases {
		kept := leases[:0]
		for _, exp := range leases {
			if now.Before(exp) {
				kept = append(kept, exp)
			}
		}
		if len(kept) == 0 {
			delete(e.anonLeases, id)
		} else {
			e.anonLeases[id] = kept
			counts[id] += len(kept)
		}
	}
	return counts
}

type scoredCandidate struct {
	id          string
	meetsFloor  bool
	score       float64
	effective   float64
	secondary   float64
	leases      int
	lastPickSeq uint64
}

func betterCandidate(a, b scoredCandidate) bool {
	if a.meetsFloor != b.meetsFloor {
		return a.meetsFloor
	}
	if math.Abs(a.score-b.score) > scoreEpsilon {
		return a.score > b.score
	}
	if a.leases != b.leases {
		return a.leases < b.leases
	}
	if math.Abs(a.effective-b.effective) > scoreEpsilon {
		return a.effective > b.effective
	}
	if math.Abs(a.secondary-b.secondary) > scoreEpsilon {
		return a.secondary > b.secondary
	}
	if a.lastPickSeq != b.lastPickSeq {
		return a.lastPickSeq < b.lastPickSeq
	}
	return a.id < b.id
}

func (e *engine) pick(req pluginapi.SchedulerPickRequest) pluginapi.SchedulerPickResponse {
	e.mu.Lock()
	defer e.mu.Unlock()

	fallback := pluginapi.SchedulerPickResponse{}
	if e.ctx.Err() != nil || !e.cfg.Enabled || len(e.cfg.Providers) == 0 || len(req.Candidates) == 0 {
		return fallback
	}
	if !requestAllowsCodex(req) {
		return fallback
	}

	now := e.now()

	// Defensively narrow to the highest manual priority tier (scheduler_across_priorities: false).
	highestPriority := req.Candidates[0].Priority
	for _, candidate := range req.Candidates[1:] {
		if candidate.Priority > highestPriority {
			highestPriority = candidate.Priority
		}
	}

	eligibleIDs := make([]string, 0, len(req.Candidates))
	eligibleSet := make(map[string]struct{}, len(req.Candidates))
	for _, candidate := range req.Candidates {
		if candidate.Priority != highestPriority {
			continue
		}
		provider := strings.ToLower(strings.TrimSpace(candidate.Provider))
		if provider != "codex" {
			// Mixed-provider highest tier: delegate so we never bias Codex over another provider.
			return fallback
		}
		if candidate.ID == "" {
			continue
		}
		// Trust core's pre-filtered availability list; recovered or partially-errored
		// accounts arrive with Status="error" until a subsequent request succeeds.
		if strings.EqualFold(strings.TrimSpace(candidate.Status), "disabled") {
			continue
		}
		if _, seen := eligibleSet[candidate.ID]; seen {
			continue
		}
		eligibleSet[candidate.ID] = struct{}{}
		eligibleIDs = append(eligibleIDs, candidate.ID)
	}
	if len(eligibleIDs) == 0 {
		return fallback
	}

	// Keep quota telemetry warm in the background without ever blocking pick().
	for _, id := range eligibleIDs {
		e.enqueueRefreshLocked(id, now)
	}

	countTokens := isCountTokensOperation(req)

	// Evaluate sticky session affinity when leases are enabled, host session affinity
	// is not explicitly off, and this is not a read-only count_tokens operation.
	sessionKey := ""
	if e.cfg.SessionLeaseSeconds > 0 && sessionAffinityAllowed(req) {
		sessionKey = extractSessionKey(req)
	}

	leaseTTL := time.Duration(e.cfg.SessionLeaseSeconds) * time.Second
	if sessionKey != "" {
		if binding, exists := e.sessions[sessionKey]; exists {
			if !now.Before(binding.ExpiresAt) {
				if !countTokens {
					delete(e.sessions, sessionKey)
				}
			} else if _, ok := eligibleSet[binding.AuthID]; !ok {
				// Bound account was removed, cooled down, disabled, or demoted from the highest tier.
				if !countTokens {
					delete(e.sessions, sessionKey)
				}
			} else {
				boundEntry := e.cache[binding.AuthID]
				boundExhausted := e.isQuotaFreshLocked(boundEntry, now) && (boundEntry.Exhausted || boundEntry.EffectiveRemaining <= 0)
				if !boundExhausted || !e.hasAlternativeHealthyLocked(eligibleIDs, binding.AuthID, now) {
					if !countTokens {
						binding.ExpiresAt = now.Add(leaseTTL)
						e.sessions[sessionKey] = binding
						e.recordPickLocked(binding.AuthID)
					}
					return pluginapi.SchedulerPickResponse{AuthID: binding.AuthID, Handled: true}
				}
				// Proactively rebind away from a confirmed exhausted account when a healthy peer is ready.
				if !countTokens {
					delete(e.sessions, sessionKey)
				}
			}
		}
	}

	var activeLeases map[string]int
	if e.cfg.SessionLeaseSeconds > 0 {
		if countTokens {
			activeLeases = e.activeLeaseCountsReadOnlyLocked(now)
		} else {
			activeLeases = e.activeLeaseCountsLocked(now)
		}
	}

	var exhaustedIDs []string
	var best scoredCandidate
	hasBest := false

	for _, id := range eligibleIDs {
		entry := e.cache[id]
		if !e.isQuotaFreshLocked(entry, now) {
			continue
		}
		if entry.Exhausted || entry.EffectiveRemaining <= 0 {
			exhaustedIDs = append(exhaustedIDs, id)
			continue
		}
		leases := activeLeases[id]
		candidate := scoredCandidate{
			id:          id,
			meetsFloor:  entry.EffectiveRemaining >= e.cfg.MinRemainingPercent,
			score:       entry.EffectiveRemaining / (1.0 + e.cfg.LeaseWeight*float64(leases)),
			effective:   entry.EffectiveRemaining,
			secondary:   entry.SecondaryRemaining,
			leases:      leases,
			lastPickSeq: e.lastPickSeq[id],
		}
		if !hasBest || betterCandidate(candidate, best) {
			best = candidate
			hasBest = true
		}
	}

	// Only delegate when no healthy fresh candidate exists (e.g., true cold start or
	// all accounts exhausted/failing). Never let a newly-added pending account stall
	// an already-warm pool or rebinding away from an exhausted account.
	if !hasBest {
		if len(exhaustedIDs) > 0 && len(exhaustedIDs) < len(eligibleIDs) {
			sort.Strings(exhaustedIDs)
			return pluginapi.SchedulerPickResponse{ExcludeCandidates: exhaustedIDs}
		}
		return fallback
	}

	if !countTokens {
		if e.cfg.SessionLeaseSeconds > 0 {
			expiresAt := now.Add(leaseTTL)
			if sessionKey != "" {
				e.setSessionBindingLocked(sessionKey, best.id, expiresAt, now)
			} else {
				e.addAnonLeaseLocked(best.id, expiresAt, now)
			}
		}
		e.recordPickLocked(best.id)
	}
	return pluginapi.SchedulerPickResponse{AuthID: best.id, Handled: true}
}

func (e *engine) activeLeaseCountsReadOnlyLocked(now time.Time) map[string]int {
	counts := make(map[string]int)
	for _, binding := range e.sessions {
		if now.Before(binding.ExpiresAt) {
			counts[binding.AuthID]++
		}
	}
	for id, leases := range e.anonLeases {
		for _, exp := range leases {
			if now.Before(exp) {
				counts[id]++
			}
		}
	}
	return counts
}

func isCountTokensOperation(req pluginapi.SchedulerPickRequest) bool {
	if len(req.Options.Metadata) == 0 {
		return false
	}
	marked, ok := req.Options.Metadata["_count_tokens_operation"].(bool)
	return ok && marked
}

func (e *engine) hasAlternativeHealthyLocked(eligibleIDs []string, excludeID string, now time.Time) bool {
	for _, id := range eligibleIDs {
		if id == excludeID {
			continue
		}
		entry := e.cache[id]
		if e.isQuotaFreshLocked(entry, now) && !entry.Exhausted && entry.EffectiveRemaining > 0 {
			return true
		}
	}
	return false
}

func requestAllowsCodex(req pluginapi.SchedulerPickRequest) bool {
	if strings.EqualFold(strings.TrimSpace(req.Provider), "codex") {
		return true
	}
	for _, provider := range req.Providers {
		if strings.EqualFold(strings.TrimSpace(provider), "codex") {
			return true
		}
	}
	return false
}

func sessionAffinityAllowed(req pluginapi.SchedulerPickRequest) bool {
	if len(req.Options.Metadata) == 0 || strings.TrimSpace(req.Model) == "" {
		return true
	}
	raw, exists := req.Options.Metadata["session_affinity_model"]
	if !exists {
		return true
	}
	// In CLIProxyAPI v8.1.20, selectionArgForSelector sets session_affinity_model
	// to "" for bare built-in selectors (routing.session-affinity: false) and to
	// the route model when SessionAffinitySelector is active.
	value, ok := raw.(string)
	if !ok {
		return true
	}
	return strings.TrimSpace(value) != ""
}

var sessionHeaderLookupOrder = []struct {
	canonical string
	name      string
}{
	{"x-claude-code-session-id", "X-Claude-Code-Session-Id"},
	{"session-id", "Session-Id"},
	{"session-id", "Session_id"},
	{"thread-id", "Thread-Id"},
	{"thread-id", "Thread_id"},
	{"x-http-session-id", "X-Http-Session-Id"},
	{"x-session-id", "X-Session-ID"},
	{"x-session-affinity", "X-Session-Affinity"},
	{"x-slot-session-id", "X-Slot-Session-Id"},
	{"x-task-id", "X-Task-ID"},
	{"x-task-id", "X-Task_ID"},
	{"x-conversation-id", "X-Conversation-Id"},
	{"x-thread-id", "X-Thread-Id"},
	{"x-client-session-id", "X-Client-Session-Id"},
	{"x-client-request-id", "X-Client-Request-Id"},
}

func extractSessionKey(req pluginapi.SchedulerPickRequest) string {
	callerScope := ""
	if len(req.Options.Metadata) > 0 {
		if scope, ok := req.Options.Metadata["caller_scope"].(string); ok {
			callerScope = strings.TrimSpace(scope)
		}
		if canonical, ok := req.Options.Metadata["canonical_session_id"].(string); ok {
			if trimmed := strings.TrimSpace(canonical); trimmed != "" {
				return callerScope + "\x00" + trimmed
			}
		}
	}
	if len(req.Options.Headers) > 0 {
		for _, entry := range sessionHeaderLookupOrder {
			if value := lookupHeader(req.Options.Headers, entry.name); value != "" {
				return callerScope + "\x00hdr:" + entry.canonical + ":" + value
			}
		}
	}
	if len(req.Options.Metadata) > 0 {
		if execID, ok := req.Options.Metadata["execution_session_id"].(string); ok {
			if trimmed := strings.TrimSpace(execID); trimmed != "" {
				if strings.HasPrefix(trimmed, "execution:") {
					return callerScope + "\x00" + trimmed
				}
				return callerScope + "\x00execution:" + trimmed
			}
		}
		if derivedID, ok := req.Options.Metadata["derived_session_id"].(string); ok {
			if trimmed := strings.TrimSpace(derivedID); trimmed != "" {
				if strings.HasPrefix(trimmed, "derived:") {
					return callerScope + "\x00" + trimmed
				}
				return callerScope + "\x00derived:" + trimmed
			}
		}
	}
	return ""
}

func lookupHeader(headers map[string][]string, target string) string {
	var matchedKeys []string
	for key := range headers {
		if strings.EqualFold(key, target) {
			matchedKeys = append(matchedKeys, key)
		}
	}
	if len(matchedKeys) == 0 {
		return ""
	}
	if len(matchedKeys) > 1 {
		sort.Strings(matchedKeys)
	}
	for _, key := range matchedKeys {
		for _, value := range headers[key] {
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}
