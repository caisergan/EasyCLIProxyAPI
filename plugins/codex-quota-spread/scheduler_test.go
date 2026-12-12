package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

var testNow = time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)

func makeCandidates(ids ...string) []pluginapi.SchedulerAuthCandidate {
	out := make([]pluginapi.SchedulerAuthCandidate, 0, len(ids))
	for _, id := range ids {
		out = append(out, pluginapi.SchedulerAuthCandidate{
			ID:       id,
			Provider: "codex",
			Status:   "active",
		})
	}
	return out
}

func codexReq(ids ...string) pluginapi.SchedulerPickRequest {
	return pluginapi.SchedulerPickRequest{
		Provider:   "codex",
		Model:      "gpt-5.6-terra",
		Candidates: makeCandidates(ids...),
	}
}

func codexSessionReq(sessionID string, ids ...string) pluginapi.SchedulerPickRequest {
	req := codexReq(ids...)
	req.Options.Metadata = map[string]any{
		"canonical_session_id":   "codex:" + sessionID,
		"session_affinity_model": req.Model,
	}
	return req
}

func seedQuota(e *engine, id string, effective, secondary float64, reset time.Time, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cache[id] = cacheEntry{
		quota: quota{
			EffectiveRemaining: effective,
			SecondaryRemaining: secondary,
			EarliestReset:      reset,
			Observed:           now,
			Valid:              true,
			Exhausted:          effective <= 0,
		},
		Attempt: now,
	}
}

func newTestEngine(t *testing.T, yamlCfg string, call hostCall) (*engine, *time.Time) {
	t.Helper()
	cfg, err := parseConfig([]byte(yamlCfg))
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	cur := testNow
	var clockMu sync.Mutex
	e := newEngine(cfg, call)
	e.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return cur
	}
	t.Cleanup(e.stop)
	return e, &cur
}

func TestParseQuotaVariants(t *testing.T) {
	future := testNow.Add(2 * time.Hour)
	sooner := testNow.Add(30 * time.Minute)

	tests := []struct {
		name          string
		raw           string
		wantValid     bool
		wantExhausted bool
		wantEffective float64
		wantSecondary float64
		wantReset     time.Time
	}{
		{
			name:          "dual window snake_case min bottleneck primary lower",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"limit_window_seconds":18000,"used_percent":90,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":5,"reset_at":%d}}}`, sooner.Unix(), future.Unix()),
			wantValid:     true,
			wantEffective: 10,
			wantSecondary: 95,
			wantReset:     sooner,
		},
		{
			name:          "dual window snake_case min bottleneck secondary lower",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"limit_window_seconds":18000,"used_percent":20,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":30,"reset_at":%d}}}`, sooner.Unix(), future.Unix()),
			wantValid:     true,
			wantEffective: 70,
			wantSecondary: 80,
			wantReset:     sooner,
		},
		{
			name:          "camelCase payload with ms reset and numeric string",
			raw:           fmt.Sprintf(`{"rateLimit":{"allowed":true,"limitReached":false,"primaryWindow":{"limitWindowSeconds":18000,"usedPercent":15,"resetAt":%d},"secondaryWindow":{"limitWindowSeconds":604800,"usedPercent":40,"resetAt":"%d"}}}`, future.UnixMilli(), sooner.Unix()),
			wantValid:     true,
			wantEffective: 60,
			wantSecondary: 85,
			wantReset:     sooner,
		},
		{
			name:          "single primary window with RFC3339 reset",
			raw:           fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":25,"reset_at":%q}}}`, future.Format(time.RFC3339)),
			wantValid:     true,
			wantEffective: 75,
			wantSecondary: 75,
			wantReset:     future,
		},
		{
			name:          "single secondary window with RFC3339Nano reset",
			raw:           fmt.Sprintf(`{"rate_limit":{"secondary_window":{"used_percent":12.5,"reset_at":%q}}}`, future.Add(123*time.Millisecond).Format(time.RFC3339Nano)),
			wantValid:     true,
			wantEffective: 87.5,
			wantSecondary: 87.5,
			wantReset:     future.Add(123 * time.Millisecond),
		},
		{
			name:          "reset_after_seconds fallback",
			raw:           `{"rate_limit":{"primary_window":{"used_percent":35,"reset_after_seconds":1800},"secondary_window":{"used_percent":10,"resetAfterSeconds":7200}}}`,
			wantValid:     true,
			wantEffective: 65,
			wantSecondary: 90,
			wantReset:     testNow.Add(30 * time.Minute),
		},
		{
			name:          "unused window with reset_after_seconds zero",
			raw:           `{"rate_limit":{"primary_window":{"used_percent":0,"reset_after_seconds":0}}}`,
			wantValid:     true,
			wantEffective: 100,
			wantSecondary: 100,
		},
		{
			name:          "limit_reached true without windows marks exhausted valid",
			raw:           `{"rate_limit":{"limit_reached":true}}`,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
		},
		{
			name:          "allowed false marks exhausted valid",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":false,"primary_window":{"used_percent":10,"reset_at":%d}}}`, future.Unix()),
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantReset:     future,
		},
		{
			name:          "used_percent 100 marks exhausted valid",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"used_percent":100,"reset_at":%d},"secondary_window":{"used_percent":20,"reset_at":%d}}}`, sooner.Unix(), future.Unix()),
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantReset:     sooner,
		},
		{
			name:          "used_percent above 100 marks exhausted valid",
			raw:           fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":105,"reset_at":%d}}}`, future.Unix()),
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantReset:     future,
		},
		{
			name:      "used_percent negative rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":-1,"reset_at":%d}}}`, future.Unix()),
			wantValid: false,
		},
		{
			name:      "used_percent NaN string rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":"NaN","reset_at":%d}}}`, future.Unix()),
			wantValid: false,
		},
		{
			name:      "used_percent null rejected when no other window",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":null,"reset_at":%d}}}`, future.Unix()),
			wantValid: false,
		},
		{
			name:      "expired reset_at in past rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Add(-time.Minute).Unix()),
			wantValid: false,
		},
		{
			name:      "reset_at equal to now rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Unix()),
			wantValid: false,
		},
		{
			name:      "malformed reset_at rejected",
			raw:       `{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":"tomorrow"}}}`,
			wantValid: false,
		},
		{
			name:      "malformed JSON rejected",
			raw:       `{not json`,
			wantValid: false,
		},
		{
			name:      "missing rate_limit rejected",
			raw:       `{"code_review_rate_limit":{"primary_window":{"used_percent":10}}}`,
			wantValid: false,
		},
		{
			name:          "ignores exhausted code_review_rate_limit and additional_rate_limits",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20,"reset_at":%d}},"code_review_rate_limit":{"allowed":false,"limit_reached":true,"primary_window":{"used_percent":100}},"additional_rate_limits":[{"limit_name":"spark","rate_limit":{"limit_reached":true,"primary_window":{"used_percent":100}}}]}`, future.Unix()),
			wantValid:     true,
			wantExhausted: false,
			wantEffective: 80,
			wantSecondary: 80,
			wantReset:     future,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseQuota([]byte(tc.raw), testNow)
			if got.Valid != tc.wantValid {
				t.Fatalf("Valid=%v want %v (got=%+v)", got.Valid, tc.wantValid, got)
			}
			if !tc.wantValid {
				return
			}
			if got.Exhausted != tc.wantExhausted {
				t.Fatalf("Exhausted=%v want %v", got.Exhausted, tc.wantExhausted)
			}
			if math.Abs(got.EffectiveRemaining-tc.wantEffective) > 1e-9 {
				t.Fatalf("EffectiveRemaining=%v want %v", got.EffectiveRemaining, tc.wantEffective)
			}
			if math.Abs(got.SecondaryRemaining-tc.wantSecondary) > 1e-9 {
				t.Fatalf("SecondaryRemaining=%v want %v", got.SecondaryRemaining, tc.wantSecondary)
			}
			if !tc.wantReset.IsZero() && !got.EarliestReset.Equal(tc.wantReset) {
				t.Fatalf("EarliestReset=%v want %v", got.EarliestReset, tc.wantReset)
			}
		})
	}
}

func TestHighestQuotaBottleneckAndSecondaryTieBreaker(t *testing.T) {
	e, _ := newTestEngine(t, "session_lease_seconds: 0", nil)
	future := testNow.Add(time.Hour)

	// Account A: 95% weekly, 10% 5h -> effective 10%.
	// Account B: 70% weekly, 80% 5h -> effective 70%.
	seedQuota(e, "a", 10, 95, future, testNow)
	seedQuota(e, "b", 70, 80, future, testNow)
	if got := e.pick(codexReq("a", "b")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("bottleneck selection: got %+v want b", got)
	}

	// Tie on effective remaining (80%), secondary window breaks tie: (80%, 100%) beats (80%, 80%).
	seedQuota(e, "a", 80, 100, future, testNow)
	seedQuota(e, "b", 80, 80, future, testNow)
	if got := e.pick(codexReq("b", "a")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("secondary tie-breaker: got %+v want a", got)
	}
}

func TestSessionSpreadBalancedPool(t *testing.T) {
	for _, mode := range []string{"distinct-sessions", "stateless"} {
		t.Run(mode, func(t *testing.T) {
			e, _ := newTestEngine(t, "", nil)
			future := testNow.Add(2 * time.Hour)
			pool := map[string]float64{
				"acc-100": 100,
				"acc-96":  96,
				"acc-92":  92,
				"acc-80":  80,
				"acc-50":  50,
				"acc-10":  10,
			}
			ids := []string{"acc-10", "acc-50", "acc-80", "acc-92", "acc-96", "acc-100"}
			for id, rem := range pool {
				seedQuota(e, id, rem, rem, future, testNow)
			}

			// Scores with lease_weight=1.0:
			// Pick 1: acc-100 (100)
			// Pick 2: acc-96  (96 vs 50)
			// Pick 3: acc-92  (92 vs 50, 48)
			// Pick 4: acc-80  (80 vs 50, 48, 46)
			// Pick 5: acc-50  (50 with 0 leases beats acc-100's 50 with 1 lease)
			// Pick 6: acc-100 (50 beats 48, 46, 40, 25, and protects acc-10 at 10)
			want := []string{"acc-100", "acc-96", "acc-92", "acc-80", "acc-50", "acc-100"}
			for i, w := range want {
				var req pluginapi.SchedulerPickRequest
				if mode == "distinct-sessions" {
					req = codexSessionReq(fmt.Sprintf("sess-%d", i+1), ids...)
				} else {
					req = codexReq(ids...)
				}
				got := e.pick(req)
				if !got.Handled || got.AuthID != w {
					t.Fatalf("pick %d: got %+v want %s", i+1, got, w)
				}
			}
		})
	}
}

func TestEqualPoolCleanRotation(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(2 * time.Hour)
	ids := []string{"a6", "a3", "a1", "a5", "a2", "a4"}
	for _, id := range ids {
		seedQuota(e, id, 100, 100, future, testNow)
	}
	want := []string{"a1", "a2", "a3", "a4", "a5", "a6", "a1", "a2", "a3", "a4", "a5", "a6"}
	for i, w := range want {
		got := e.pick(codexSessionReq(fmt.Sprintf("s-%d", i+1), ids...))
		if !got.Handled || got.AuthID != w {
			t.Fatalf("pick %d: got %+v want %s", i+1, got, w)
		}
	}
}

func TestStickySessionsAndFailover(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)
	seedQuota(e, "c", 40, 40, future, testNow)

	// Session 1 Turn 1 -> a.
	if got := e.pick(codexSessionReq("sess-1", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("sess-1 turn 1: got %+v want a", got)
	}
	// Even if a drops to 60% while b is 85%, Session 1 stays pinned to a and holds only 1 lease.
	seedQuota(e, "a", 60, 60, future, testNow)
	for turn := 2; turn <= 5; turn++ {
		if got := e.pick(codexSessionReq("sess-1", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
			t.Fatalf("sess-1 turn %d: got %+v want a", turn, got)
		}
	}
	// Session 2 Turn 1 -> b (85 vs a=60/2=30 vs c=40).
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("sess-2 turn 1: got %+v want b", got)
	}
	// Session 2 Turn 2 stays pinned to b even after b drops to 50%.
	seedQuota(e, "b", 50, 50, future, testNow)
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("sess-2 turn 2: got %+v want b", got)
	}
	// If Session 1's bound account 'a' is removed from candidates (e.g., cooled down), rebind cleanly.
	if got := e.pick(codexSessionReq("sess-1", "b", "c")); !got.Handled || got.AuthID != "c" {
		// b has 1 lease (50/2=25), c has 0 leases (40) -> c wins!
		t.Fatalf("sess-1 failover: got %+v want c", got)
	}
	// If Session 2's bound account 'b' becomes confirmed exhausted while 'a' is healthy, rebind away from b.
	seedQuota(e, "b", 0, 0, future, testNow)
	seedQuota(e, "a", 80, 80, future, testNow)
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("sess-2 exhausted rebind: got %+v want a", got)
	}
}

func TestSessionAffinityDisabledByHostMetadata(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)

	req := codexReq("a", "b")
	req.Options.Metadata = map[string]any{
		"canonical_session_id":   "codex:same-sess",
		"session_affinity_model": "", // Host explicitly indicates routing.session-affinity: false
	}
	if got := e.pick(req); !got.Handled || got.AuthID != "a" {
		t.Fatalf("pick 1: got %+v want a", got)
	}
	// Without sticky pinning, the second request spreads to b via anonymous lease.
	if got := e.pick(req); !got.Handled || got.AuthID != "b" {
		t.Fatalf("pick 2: got %+v want b", got)
	}
}

func TestLeaseExpiryAndPureHighestQuotaModes(t *testing.T) {
	t.Run("lease expiry restores highest quota", func(t *testing.T) {
		cfg, _ := parseConfig([]byte("session_lease_seconds: 60\nrefresh_seconds: 300\nfreshness_seconds: 600"))
		now := testNow
		e := newEngine(cfg, nil)
		e.now = func() time.Time { return now }
		t.Cleanup(e.stop)

		future := now.Add(2 * time.Hour)
		seedQuota(e, "a", 95, 95, future, now)
		seedQuota(e, "b", 85, 85, future, now)

		if got := e.pick(codexReq("a", "b")); got.AuthID != "a" {
			t.Fatalf("pick 1=%s want a", got.AuthID)
		}
		if got := e.pick(codexReq("a", "b")); got.AuthID != "b" {
			t.Fatalf("pick 2=%s want b", got.AuthID)
		}
		// Advance past 60s lease TTL; leases expire, so highest-quota 'a' wins again.
		now = now.Add(61 * time.Second)
		if got := e.pick(codexReq("a", "b")); got.AuthID != "a" {
			t.Fatalf("post-expiry pick=%s want a", got.AuthID)
		}
	})

	t.Run("lease_weight zero is pure highest quota", func(t *testing.T) {
		e, _ := newTestEngine(t, "lease_weight: 0", nil)
		future := testNow.Add(time.Hour)
		seedQuota(e, "a", 95, 95, future, testNow)
		seedQuota(e, "b", 85, 85, future, testNow)
		for i := 0; i < 4; i++ {
			if got := e.pick(codexSessionReq(fmt.Sprintf("s-%d", i), "a", "b")); got.AuthID != "a" {
				t.Fatalf("pick %d=%s want a", i, got.AuthID)
			}
		}
	})

	t.Run("session_lease_seconds zero is pure highest quota", func(t *testing.T) {
		e, _ := newTestEngine(t, "session_lease_seconds: 0", nil)
		future := testNow.Add(time.Hour)
		seedQuota(e, "a", 95, 95, future, testNow)
		seedQuota(e, "b", 85, 85, future, testNow)
		for i := 0; i < 4; i++ {
			if got := e.pick(codexReq("a", "b")); got.AuthID != "a" {
				t.Fatalf("pick %d=%s want a", i, got.AuthID)
			}
		}
	})
}

func TestSoftReserveFloor(t *testing.T) {
	e, _ := newTestEngine(t, "min_remaining_percent: 5.0", nil)
	future := testNow.Add(time.Hour)

	// Account 'low' (4%, 0 leases) is below soft floor; 'healthy' (10%, 3 leases -> score 2.5) is above floor.
	seedQuota(e, "low", 4, 4, future, testNow)
	seedQuota(e, "healthy", 10, 10, future, testNow)
	e.mu.Lock()
	for i := 0; i < 3; i++ {
		e.anonLeases["healthy"] = append(e.anonLeases["healthy"], testNow.Add(time.Hour))
	}
	e.mu.Unlock()
	if got := e.pick(codexReq("low", "healthy")); !got.Handled || got.AuthID != "healthy" {
		t.Fatalf("soft floor violated: got %+v want healthy", got)
	}

	// If ALL accounts are below soft floor but > 0, pick highest positive account rather than stranding traffic.
	seedQuota(e, "healthy", 2, 2, future, testNow)
	if got := e.pick(codexReq("low", "healthy")); !got.Handled || got.AuthID != "low" {
		t.Fatalf("below-floor fallback failed: got %+v want low", got)
	}

	// If ALL accounts are exhausted (0%), delegate to host.
	seedQuota(e, "low", 0, 0, future, testNow)
	seedQuota(e, "healthy", 0, 0, future, testNow)
	if got := e.pick(codexReq("low", "healthy")); got.Handled {
		t.Fatalf("all exhausted must delegate: got %+v", got)
	}
}

func TestPartialFailureAndExhaustedResilience(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(time.Hour)

	// 'a' exhausted, 'b' failed fetch (Attempt set, Valid=false), 'c' healthy (70%), 'd' healthy (60%).
	seedQuota(e, "a", 0, 0, future, testNow)
	e.mu.Lock()
	e.cache["b"] = cacheEntry{quota: quota{Valid: false}, Attempt: testNow}
	e.mu.Unlock()
	seedQuota(e, "c", 70, 70, future, testNow)
	seedQuota(e, "d", 60, 60, future, testNow)

	if got := e.pick(codexSessionReq("s1", "a", "b", "c", "d")); !got.Handled || got.AuthID != "c" {
		t.Fatalf("pick 1 with partial failure/exhaustion: got %+v want c", got)
	}
	if got := e.pick(codexSessionReq("s2", "a", "b", "c", "d")); !got.Handled || got.AuthID != "d" {
		t.Fatalf("pick 2 with partial failure/exhaustion: got %+v want d", got)
	}
}

func TestExpiredResetInvalidationAndThrottledRefresh(t *testing.T) {
	var calls atomic.Int32
	now := testNow
	var clockMu sync.Mutex
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		now = now.Add(d)
	}

	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			value = map[string]any{"files": []pluginapi.HostAuthFileEntry{{ID: "a", Provider: "codex", AuthIndex: "idx-a"}}}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			calls.Add(1)
			// Return a snapshot whose window resets in 20s from initial testNow.
			// After clock advances past testNow+20s, upstream still returns old reset_at (simulating clock skew).
			body := fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":30,"reset_at":%d}}}`, testNow.Add(20*time.Second).Unix())
			value = pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(body)}
		default:
			return fmt.Errorf("unexpected %s", method)
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	cfg, _ := parseConfig([]byte("refresh_seconds: 60\nfreshness_seconds: 180\nrefresh_workers: 2"))
	e := newEngine(cfg, call)
	e.now = getNow
	t.Cleanup(e.stop)

	waitIdle := func() {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			e.mu.Lock()
			pending := e.pending["a"]
			e.mu.Unlock()
			if !pending {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("refresh did not finish")
	}

	// Cold start enqueues initial fetch.
	if e.pick(codexReq("a")).Handled {
		t.Fatal("cold start must delegate")
	}
	waitIdle()
	if calls.Load() != 1 {
		t.Fatalf("calls=%d want 1", calls.Load())
	}
	if got := e.pick(codexReq("a")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("warm pick failed: %+v", got)
	}

	// Advance 21s: window reset_at (20s) is now in the past, while refresh_seconds is 60s.
	// Snapshot must be treated as expired AND re-fetched immediately (>= 10s reset backoff).
	advance(21 * time.Second)
	if got := e.pick(codexReq("a")); got.Handled {
		t.Fatalf("expired window reset must invalidate cache: %+v", got)
	}
	waitIdle()
	if calls.Load() != 2 {
		t.Fatalf("expected immediate reset refresh; calls=%d want 2", calls.Load())
	}

	// Hammer pick() 50 times immediately afterward: must NOT storm upstream because Attempt was just updated!
	for i := 0; i < 50; i++ {
		e.pick(codexReq("a"))
	}
	waitIdle()
	if calls.Load() != 2 {
		t.Fatalf("refresh storm detected: calls=%d want 2", calls.Load())
	}
}

func TestPriorityProviderStatusAndDuplicateCandidates(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(time.Hour)
	seedQuota(e, "low-prio", 100, 100, future, testNow)
	seedQuota(e, "high-prio", 20, 20, future, testNow)

	// Priority 10 tier must never be bypassed for Priority 0 tier even with lower quota.
	req := pluginapi.SchedulerPickRequest{
		Provider: "codex",
		Model:    "gpt-5.6-terra",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "low-prio", Provider: "codex", Priority: 0, Status: "active"},
			{ID: "high-prio", Provider: "codex", Priority: 10, Status: "active"},
		},
	}
	if got := e.pick(req); !got.Handled || got.AuthID != "high-prio" {
		t.Fatalf("priority tier violated: got %+v want high-prio", got)
	}

	// If highest priority tier is exhausted, never leak to lower priority tier (delegate to host).
	seedQuota(e, "high-prio", 0, 0, future, testNow)
	if got := e.pick(req); got.Handled {
		t.Fatalf("leaked to lower priority tier: %+v", got)
	}

	// Non-codex request delegates.
	if e.pick(pluginapi.SchedulerPickRequest{
		Provider:   "claude",
		Candidates: []pluginapi.SchedulerAuthCandidate{{ID: "low-prio", Provider: "codex", Status: "active"}},
	}).Handled {
		t.Fatal("non-codex request must delegate")
	}

	// Mixed-provider highest tier delegates.
	if e.pick(pluginapi.SchedulerPickRequest{
		Provider:  "mixed",
		Providers: []string{"codex", "claude"},
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "low-prio", Provider: "codex", Status: "active"},
			{ID: "claude-1", Provider: "claude", Status: "active"},
		},
	}).Handled {
		t.Fatal("mixed-provider highest tier must delegate")
	}

	// Non-active statuses and empty IDs are skipped without breaking healthy active candidates;
	// if all candidates are non-active, delegate.
	seedQuota(e, "disabled-acc", 100, 100, future, testNow)
	seedQuota(e, "active-acc", 50, 50, future, testNow)
	statusReq := pluginapi.SchedulerPickRequest{
		Provider: "codex",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "", Provider: "codex", Status: "active"},
			{ID: "disabled-acc", Provider: "codex", Status: "disabled"},
			{ID: "err-acc", Provider: "codex", Status: "error"},
			{ID: "pend-acc", Provider: "codex", Status: "pending"},
			{ID: "active-acc", Provider: "codex", Status: "active"},
			{ID: "active-acc", Provider: "codex", Status: "active"}, // duplicate ID
		},
	}
	if got := e.pick(statusReq); !got.Handled || got.AuthID != "active-acc" {
		t.Fatalf("non-active status/duplicate handling failed: %+v", got)
	}

	allInactive := pluginapi.SchedulerPickRequest{
		Provider: "codex",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "disabled-acc", Provider: "codex", Status: "disabled"},
			{ID: "err-acc", Provider: "codex", Status: "error"},
		},
	}
	if got := e.pick(allInactive); got.Handled {
		t.Fatalf("all non-active candidates must delegate: %+v", got)
	}
}

func TestConfigValidation(t *testing.T) {
	invalid := []string{
		"providers: [claude]",
		"providers: null",
		"providers: [1]",
		"providers: codex",
		"enabled: null",
		"enabled: 'true'",
		"priority: 1.5",
		"refresh_seconds: 0",
		"refresh_seconds: 3601",
		"refresh_seconds: 1.5",
		"refresh_seconds: 181", // > default freshness_seconds 180
		"freshness_seconds: 59",
		"freshness_seconds: 7201",
		"timeout_seconds: 0",
		"timeout_seconds: 31",
		"session_lease_seconds: -1",
		"session_lease_seconds: 86401",
		"session_lease_seconds: 10.5",
		"lease_weight: -0.1",
		"lease_weight: 10.1",
		"lease_weight: .nan",
		"lease_weight: .inf",
		"lease_weight: -.inf",
		"lease_weight: '1.0'",
		"lease_weight: null",
		"min_remaining_percent: -1",
		"min_remaining_percent: 99.1",
		"min_remaining_percent: .nan",
		"min_remaining_percent: .inf",
		"min_remaining_percent: true",
		"refresh_workers: 0",
		"refresh_workers: 17",
		"refresh_workers: 2.5",
		"unknown_field: true",
		"enabled: true\nenabled: false",
		"enabled: true\n---\nenabled: false",
		"null",
		"[1, 2, 3]",
	}
	for _, raw := range invalid {
		if _, err := parseConfig([]byte(raw)); err == nil {
			t.Fatalf("expected error for invalid config %q", raw)
		}
	}

	valid := `
enabled: true
priority: 2
providers: [codex]
refresh_seconds: 30
freshness_seconds: 120
timeout_seconds: 5
session_lease_seconds: 1800
lease_weight: 2
min_remaining_percent: 7.5
refresh_workers: 8
`
	cfg, err := parseConfig([]byte(valid))
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if cfg.RefreshSeconds != 30 || cfg.FreshnessSeconds != 120 || cfg.TimeoutSeconds != 5 ||
		cfg.SessionLeaseSeconds != 1800 || cfg.LeaseWeight != 2.0 || cfg.MinRemainingPercent != 7.5 ||
		cfg.RefreshWorkers != 8 {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}

	emptyProviders, err := parseConfig([]byte("providers: []"))
	if err != nil || len(emptyProviders.Providers) != 0 {
		t.Fatalf("empty providers slice must be valid: cfg=%+v err=%v", emptyProviders, err)
	}
	e := newEngine(emptyProviders, nil)
	t.Cleanup(e.stop)
	seedQuota(e, "a", 100, 100, testNow.Add(time.Hour), testNow)
	if e.pick(codexReq("a")).Handled {
		t.Fatal("empty providers must pause scheduling")
	}
}

func TestConcurrentPicksRefreshAndCancel(t *testing.T) {
	var fetches atomic.Int32
	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			files := make([]pluginapi.HostAuthFileEntry, 0, 6)
			for i := 0; i < 6; i++ {
				id := fmt.Sprintf("acc-%d", i)
				files = append(files, pluginapi.HostAuthFileEntry{ID: id, Provider: "codex", AuthIndex: "idx-" + id})
			}
			value = map[string]any{"files": files}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			fetches.Add(1)
			body := fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Add(time.Hour).Unix())
			value = pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(body)}
		case pluginabi.MethodHostHTTPCancel:
			return nil
		default:
			return fmt.Errorf("unexpected %s", method)
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	e, _ := newTestEngine(t, "refresh_workers: 4", call)
	ids := []string{"acc-0", "acc-1", "acc-2", "acc-3", "acc-4", "acc-5"}
	for i, id := range ids {
		seedQuota(e, id, float64(50+i*8), 100, testNow.Add(time.Hour), testNow)
	}

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for turn := 0; turn < 100; turn++ {
				if turn%2 == 0 {
					e.pick(codexSessionReq(fmt.Sprintf("sess-%d-%d", workerID, turn%5), ids...))
				} else {
					e.pick(codexReq(ids...))
				}
			}
		}(g)
	}
	e.cancel()
	wg.Wait()
	if e.pick(codexReq(ids...)).Handled {
		t.Fatal("canceled engine must delegate")
	}
}

func TestParallelRefreshWorkersWarmInParallel(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	release := make(chan struct{})
	reached := make(chan struct{}, 16)

	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			files := make([]pluginapi.HostAuthFileEntry, 0, 4)
			for i := 0; i < 4; i++ {
				id := fmt.Sprintf("p-%d", i)
				files = append(files, pluginapi.HostAuthFileEntry{ID: id, Provider: "codex", AuthIndex: "idx-" + id})
			}
			value = map[string]any{"files": files}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			reached <- struct{}{}
			<-release
			inFlight.Add(-1)
			body := fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":10,"reset_at":%d}}}`, testNow.Add(time.Hour).Unix())
			value = pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(body)}
		case pluginabi.MethodHostHTTPCancel:
			return nil
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	e, _ := newTestEngine(t, "refresh_workers: 4", call)
	if e.pick(codexReq("p-0", "p-1", "p-2", "p-3")).Handled {
		t.Fatal("cold start must delegate")
	}
	for i := 0; i < 4; i++ {
		select {
		case <-reached:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected 4 parallel refreshes, only %d started", i)
		}
	}
	close(release)
	if maxInFlight.Load() < 4 {
		t.Fatalf("maxInFlight=%d want 4", maxInFlight.Load())
	}
}

func TestFetchUsesHostInterfacesAndCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	canceled := make(chan struct{})

	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			value = map[string]any{"files": []pluginapi.HostAuthFileEntry{{ID: "a", Provider: "codex", AuthIndex: "idx"}}}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"test-token","account_id":"acct-1"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op-1"}
		case pluginabi.MethodHostHTTPDo:
			if req.(map[string]any)["url"] != quotaURL {
				t.Errorf("unexpected quota URL: %v", req.(map[string]any)["url"])
			}
			close(started)
			<-canceled
			return context.Canceled
		case pluginabi.MethodHostHTTPCancel:
			close(canceled)
			return nil
		default:
			t.Errorf("unexpected host callback: %s", method)
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if fetchQuota(ctx, call, "a", testNow).Valid {
			t.Error("canceled fetch must not return valid quota")
		}
	}()

	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP cancel propagation hung")
	}
}

func TestBoundedMemoryCaps(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	e.mu.Lock()
	defer e.mu.Unlock()

	for i := 0; i < maxCacheEntries+50; i++ {
		id := fmt.Sprintf("acc-%04d", i)
		e.storeCacheLocked(id, cacheEntry{Attempt: testNow.Add(time.Duration(i) * time.Second)})
		e.recordPickLocked(id)
		e.addAnonLeaseLocked(id, testNow.Add(time.Hour), testNow)
	}
	if len(e.cache) != maxCacheEntries {
		t.Fatalf("cache size=%d want %d", len(e.cache), maxCacheEntries)
	}
	if len(e.lastPickSeq) != maxCacheEntries {
		t.Fatalf("lastPickSeq size=%d want %d", len(e.lastPickSeq), maxCacheEntries)
	}
	if len(e.anonLeases) != maxAnonLeaseAccounts {
		t.Fatalf("anonLeases accounts=%d want %d", len(e.anonLeases), maxAnonLeaseAccounts)
	}

	for i := 0; i < maxAnonLeasesPerAccount+50; i++ {
		e.addAnonLeaseLocked("burst", testNow.Add(time.Duration(i+1)*time.Minute), testNow)
	}
	if len(e.anonLeases["burst"]) != maxAnonLeasesPerAccount {
		t.Fatalf("per-account anon leases=%d want %d", len(e.anonLeases["burst"]), maxAnonLeasesPerAccount)
	}

	for i := 0; i < maxSessionBindings+100; i++ {
		e.setSessionBindingLocked(fmt.Sprintf("sess-%05d", i), "acc-0", testNow.Add(time.Duration(i+1)*time.Second), testNow)
	}
	if len(e.sessions) != maxSessionBindings {
		t.Fatalf("sessions size=%d want %d", len(e.sessions), maxSessionBindings)
	}
}

func TestLifecycleAndInvalidReconfigure(t *testing.T) {
	defer shutdown()
	if _, err := dispatch(pluginabi.MethodPluginRegister, []byte(`{}`)); err != nil {
		t.Fatalf("register failed: %v", err)
	}
	previous := runtimeState.worker
	if previous == nil {
		t.Fatal("register did not initialize worker")
	}

	raw, _ := json.Marshal(map[string]any{"config_yaml": []byte("lease_weight: -1")})
	if _, err := dispatch(pluginabi.MethodPluginReconfigure, raw); err == nil {
		t.Fatal("invalid reconfigure accepted")
	}
	if runtimeState.worker != previous || previous.ctx.Err() != nil {
		t.Fatal("invalid reconfigure replaced or stopped active worker")
	}

	raw, _ = json.Marshal(map[string]any{"config_yaml": []byte("enabled: false")})
	if _, err := dispatch(pluginabi.MethodPluginReconfigure, raw); err != nil {
		t.Fatalf("valid reconfigure failed: %v", err)
	}
	if previous.ctx.Err() == nil || runtimeState.worker.pick(codexReq("a")).Handled {
		t.Fatal("disable reconfigure did not stop old worker and delegate")
	}

	if _, err := dispatch(pluginabi.MethodPluginQuiesce, nil); err != nil {
		t.Fatalf("quiesce failed: %v", err)
	}
	result, err := dispatch(pluginabi.MethodSchedulerPick, []byte(`{}`))
	if err != nil || result.(pluginapi.SchedulerPickResponse).Handled || runtimeState.worker != nil {
		t.Fatalf("quiesced plugin must delegate: result=%+v err=%v", result, err)
	}
}
