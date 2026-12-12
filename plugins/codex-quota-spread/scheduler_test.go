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

type testClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newTestClock(start time.Time) *testClock {
	return &testClock{cur: start}
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *testClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = t
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = c.cur.Add(d)
}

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

func newTestEngine(t *testing.T, yamlCfg string, call hostCall) (*engine, *testClock) {
	t.Helper()
	cfg, err := parseConfig([]byte(yamlCfg))
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	clock := newTestClock(testNow)
	e := newEngine(cfg, call)
	e.now = clock.now
	t.Cleanup(e.stop)
	return e, clock
}

func TestParseQuotaVariants(t *testing.T) {
	nowWithSubSec := testNow.Add(500 * time.Millisecond)
	future := nowWithSubSec.Add(2 * time.Hour)
	sooner := nowWithSubSec.Add(30 * time.Minute)

	tests := []struct {
		name          string
		raw           string
		now           time.Time
		wantValid     bool
		wantExhausted bool
		wantEffective float64
		wantSecondary float64
		wantReset     time.Time
		wantZeroReset bool
	}{
		{
			name:          "dual window snake_case min bottleneck primary lower",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"limit_window_seconds":18000,"used_percent":90,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":5,"reset_at":%d}}}`, sooner.Unix(), future.Unix()),
			now:           testNow,
			wantValid:     true,
			wantEffective: 10,
			wantSecondary: 95,
			wantReset:     time.Unix(sooner.Unix(), 0),
		},
		{
			name:          "dual window snake_case min bottleneck secondary lower",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"limit_window_seconds":18000,"used_percent":20,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":30,"reset_at":%d}}}`, sooner.Unix(), future.Unix()),
			now:           testNow,
			wantValid:     true,
			wantEffective: 70,
			wantSecondary: 80,
			wantReset:     time.Unix(sooner.Unix(), 0),
		},
		{
			name:          "camelCase payload with ms reset and numeric string",
			raw:           fmt.Sprintf(`{"rateLimit":{"allowed":true,"limitReached":false,"primaryWindow":{"limitWindowSeconds":18000,"usedPercent":15,"resetAt":%d},"secondaryWindow":{"limitWindowSeconds":604800,"usedPercent":40,"resetAt":"%d"}}}`, future.UnixMilli(), sooner.Unix()),
			now:           testNow,
			wantValid:     true,
			wantEffective: 60,
			wantSecondary: 85,
			wantReset:     time.Unix(sooner.Unix(), 0),
		},
		{
			name:          "single primary window with RFC3339 reset",
			raw:           fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":25,"reset_at":%q}}}`, future.Truncate(time.Second).Format(time.RFC3339)),
			now:           testNow,
			wantValid:     true,
			wantEffective: 75,
			wantSecondary: 75,
			wantReset:     future.Truncate(time.Second),
		},
		{
			name:          "single secondary window with RFC3339Nano reset",
			raw:           fmt.Sprintf(`{"rate_limit":{"secondary_window":{"used_percent":12.5,"reset_at":%q}}}`, testNow.Add(2*time.Hour+123*time.Millisecond).Format(time.RFC3339Nano)),
			now:           testNow,
			wantValid:     true,
			wantEffective: 87.5,
			wantSecondary: 87.5,
			wantReset:     testNow.Add(2*time.Hour + 123*time.Millisecond),
		},
		{
			name:          "reset_after_seconds fallback",
			raw:           `{"rate_limit":{"primary_window":{"used_percent":35,"reset_after_seconds":1800},"secondary_window":{"used_percent":10,"resetAfterSeconds":7200}}}`,
			now:           testNow,
			wantValid:     true,
			wantEffective: 65,
			wantSecondary: 90,
			wantReset:     testNow.Add(30 * time.Minute),
		},
		{
			name:          "idle used_percent 0 with reset_at floor(now) and reset_after_seconds 0",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"used_percent":0,"reset_at":%d,"reset_after_seconds":0},"secondary_window":{"used_percent":0,"reset_at":%d,"reset_after_seconds":0}}}`, testNow.Unix(), testNow.Unix()),
			now:           nowWithSubSec,
			wantValid:     true,
			wantEffective: 100,
			wantSecondary: 100,
			wantZeroReset: true,
		},
		{
			name:          "idle used_percent 0 with reset_at 0",
			raw:           `{"rate_limit":{"primary_window":{"used_percent":0,"reset_at":0,"reset_after_seconds":0}}}`,
			now:           nowWithSubSec,
			wantValid:     true,
			wantEffective: 100,
			wantSecondary: 100,
			wantZeroReset: true,
		},
		{
			name:          "idle used_percent 0 with past reset_at accepted as idle",
			raw:           fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"reset_at":%d}}}`, testNow.Add(-5*time.Second).Unix()),
			now:           nowWithSubSec,
			wantValid:     true,
			wantEffective: 100,
			wantSecondary: 100,
			wantZeroReset: true,
		},
		{
			name:          "active window clock-skew reset_at falls back to positive reset_after_seconds",
			raw:           fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d,"reset_after_seconds":1800}}}`, testNow.Add(-5*time.Second).Unix()),
			now:           testNow,
			wantValid:     true,
			wantEffective: 80,
			wantSecondary: 80,
			wantReset:     testNow.Add(30 * time.Minute),
		},
		{
			name:          "limit_reached true without windows marks exhausted valid",
			raw:           `{"rate_limit":{"limit_reached":true}}`,
			now:           testNow,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
		},
		{
			name:          "allowed false with past reset_at stays exhausted valid",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":false,"primary_window":{"used_percent":10,"reset_at":%d}}}`, testNow.Add(-time.Minute).Unix()),
			now:           testNow,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantZeroReset: true,
		},
		{
			name:          "limit_reached true with malformed reset_at stays exhausted valid",
			raw:           `{"rate_limit":{"limit_reached":true,"primary_window":{"used_percent":100,"reset_at":"tomorrow"}}}`,
			now:           testNow,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantZeroReset: true,
		},
		{
			name:          "used_percent 100 with past reset_at stays exhausted valid",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"used_percent":100,"reset_at":%d},"secondary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Add(-time.Second).Unix(), future.Unix()),
			now:           testNow,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantReset:     time.Unix(future.Unix(), 0),
		},
		{
			name:          "used_percent above 100 with zero reset_at stays exhausted valid",
			raw:           `{"rate_limit":{"primary_window":{"used_percent":105,"reset_at":0}}}`,
			now:           testNow,
			wantValid:     true,
			wantExhausted: true,
			wantEffective: 0,
			wantZeroReset: true,
		},
		{
			name:      "used_percent negative rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":-1,"reset_at":%d}}}`, future.Unix()),
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "used_percent NaN string rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":"NaN","reset_at":%d}}}`, future.Unix()),
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "used_percent null rejected when no other window",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":null,"reset_at":%d}}}`, future.Unix()),
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "active non-idle expired reset_at without reset_after_seconds rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Add(-time.Minute).Unix()),
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "active non-idle reset_at equal to now without reset_after_seconds rejected",
			raw:       fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":%d}}}`, testNow.Unix()),
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "malformed reset_at rejected",
			raw:       `{"rate_limit":{"primary_window":{"used_percent":20,"reset_at":"tomorrow"}}}`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "reset_after_seconds huge overflow rejected",
			raw:       `{"rate_limit":{"primary_window":{"used_percent":20,"reset_after_seconds":1e20}}}`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "reset_after_seconds exceeding max year bound rejected",
			raw:       `{"rate_limit":{"primary_window":{"used_percent":20,"reset_after_seconds":35000000}}}`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "reset_after_seconds negative rejected",
			raw:       `{"rate_limit":{"primary_window":{"used_percent":20,"reset_after_seconds":-10}}}`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "malformed JSON rejected",
			raw:       `{not json`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:      "missing rate_limit rejected",
			raw:       `{"code_review_rate_limit":{"primary_window":{"used_percent":10}}}`,
			now:       testNow,
			wantValid: false,
		},
		{
			name:          "ignores exhausted code_review_rate_limit and additional_rate_limits",
			raw:           fmt.Sprintf(`{"rate_limit":{"allowed":true,"primary_window":{"used_percent":20,"reset_at":%d}},"code_review_rate_limit":{"allowed":false,"limit_reached":true,"primary_window":{"used_percent":100}},"additional_rate_limits":[{"limit_name":"spark","rate_limit":{"limit_reached":true,"primary_window":{"used_percent":100}}}]}`, future.Unix()),
			now:           testNow,
			wantValid:     true,
			wantExhausted: false,
			wantEffective: 80,
			wantSecondary: 80,
			wantReset:     time.Unix(future.Unix(), 0),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseQuota([]byte(tc.raw), tc.now)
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
			if tc.wantZeroReset && !got.EarliestReset.IsZero() {
				t.Fatalf("EarliestReset=%v want zero", got.EarliestReset)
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

	seedQuota(e, "a", 10, 95, future, testNow)
	seedQuota(e, "b", 70, 80, future, testNow)
	if got := e.pick(codexReq("a", "b")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("bottleneck selection: got %+v want b", got)
	}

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

	if got := e.pick(codexSessionReq("sess-1", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("sess-1 turn 1: got %+v want a", got)
	}
	seedQuota(e, "a", 60, 60, future, testNow)
	for turn := 2; turn <= 5; turn++ {
		if got := e.pick(codexSessionReq("sess-1", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
			t.Fatalf("sess-1 turn %d: got %+v want a", turn, got)
		}
	}
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("sess-2 turn 1: got %+v want b", got)
	}
	seedQuota(e, "b", 50, 50, future, testNow)
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("sess-2 turn 2: got %+v want b", got)
	}
	if got := e.pick(codexSessionReq("sess-1", "b", "c")); !got.Handled || got.AuthID != "c" {
		t.Fatalf("sess-1 failover: got %+v want c", got)
	}
	seedQuota(e, "b", 0, 0, future, testNow)
	seedQuota(e, "a", 80, 80, future, testNow)
	if got := e.pick(codexSessionReq("sess-2", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("sess-2 exhausted rebind: got %+v want a", got)
	}
}

func TestDerivedSessionIDStickinessAndCallerScope(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)

	makeDerivedReq := func(callerScope, derivedID string) pluginapi.SchedulerPickRequest {
		req := codexReq("a", "b")
		req.Options.Metadata = map[string]any{
			"caller_scope":           callerScope,
			"derived_session_id":     derivedID,
			"session_affinity_model": req.Model,
		}
		return req
	}

	if got := e.pick(makeDerivedReq("caller-1", "ctx:v1:thread-alpha")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("derived turn 1: got %+v want a", got)
	}
	// Quota shifts so b > a, but same derived_session_id stays pinned to a.
	seedQuota(e, "a", 50, 50, future, testNow)
	if got := e.pick(makeDerivedReq("caller-1", "ctx:v1:thread-alpha")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("derived turn 2 drifted: got %+v want a", got)
	}
	// Different caller_scope with same derived_session_id must NOT collide; spreads to b.
	if got := e.pick(makeDerivedReq("caller-2", "ctx:v1:thread-alpha")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("different caller_scope collided: got %+v want b", got)
	}
	// Different derived_session_id for caller-1 also spreads cleanly.
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 50, 50, future, testNow)
	if got := e.pick(makeDerivedReq("caller-1", "ctx:v1:thread-beta")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("new derived session: got %+v want a", got)
	}
}

func TestWarmPoolNotBlockedByNewPendingAccountAndExcludesExhausted(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			value = map[string]any{"files": []pluginapi.HostAuthFileEntry{{ID: "c", Provider: "codex", AuthIndex: "idx-c"}}}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			<-release
			return context.Canceled
		case pluginabi.MethodHostHTTPCancel:
			return nil
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	e, _ := newTestEngine(t, "refresh_workers: 2", call)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)

	// New account 'c' has never been attempted and will hang in background fetch.
	// Warm pool [a, b] MUST keep spreading immediately without delegating!
	if got := e.pick(codexSessionReq("s1", "a", "b", "c")); !got.Handled || got.AuthID != "a" {
		t.Fatalf("warm pool stalled by new pending account: got %+v want a", got)
	}
	if got := e.pick(codexSessionReq("s2", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("warm pool spread stalled by new pending account: got %+v want b", got)
	}

	// Rebinding away from confirmed-exhausted 'a' while 'c' is still pending MUST pick healthy 'b' (never delegate!).
	seedQuota(e, "a", 0, 0, future, testNow)
	if got := e.pick(codexSessionReq("s1", "a", "b", "c")); !got.Handled || got.AuthID != "b" {
		t.Fatalf("exhausted rebind stalled by pending account: got %+v want b", got)
	}

	// If NO healthy fresh candidate exists ('a' and 'b' exhausted, 'c' pending),
	// delegate with ExcludeCandidates: ["a", "b"] so core cannot route to known-exhausted accounts.
	seedQuota(e, "b", 0, 0, future, testNow)
	got := e.pick(codexSessionReq("s3", "a", "b", "c"))
	if got.Handled {
		t.Fatalf("must delegate when no healthy fresh candidate exists: %+v", got)
	}
	if len(got.ExcludeCandidates) != 2 || got.ExcludeCandidates[0] != "a" || got.ExcludeCandidates[1] != "b" {
		t.Fatalf("ExcludeCandidates=%v want [a b]", got.ExcludeCandidates)
	}

	// If ALL eligible candidates are exhausted, do NOT exclude all of them (leave ExcludeCandidates empty).
	allEx := e.pick(codexSessionReq("s4", "a", "b"))
	if allEx.Handled || len(allEx.ExcludeCandidates) != 0 {
		t.Fatalf("all-exhausted delegation must not exclude all candidates: %+v", allEx)
	}
}

func TestCountTokensOperationDoesNotMutateLeasesOrBindings(t *testing.T) {
	e, clock := newTestEngine(t, "session_lease_seconds: 600", nil)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)

	ctReq := codexSessionReq("sess-ct", "a", "b")
	ctReq.Options.Metadata["_count_tokens_operation"] = true

	// Unbound count_tokens request returns a healthy pick without creating bindings, leases, or advancing pickSeq.
	if got := e.pick(ctReq); !got.Handled || got.AuthID != "a" {
		t.Fatalf("count_tokens pick: got %+v want a", got)
	}
	e.mu.Lock()
	if len(e.sessions) != 0 || len(e.anonLeases) != 0 || e.pickSeq != 0 {
		t.Fatalf("count_tokens mutated state: sessions=%d anonLeases=%d pickSeq=%d", len(e.sessions), len(e.anonLeases), e.pickSeq)
	}
	e.mu.Unlock()

	// Real request binds sess-ct -> a.
	realReq := codexSessionReq("sess-ct", "a", "b")
	if got := e.pick(realReq); !got.Handled || got.AuthID != "a" {
		t.Fatalf("real pick: got %+v want a", got)
	}
	e.mu.Lock()
	initialExp := e.sessions["\x00codex:sess-ct"].ExpiresAt
	initialSeq := e.pickSeq
	e.mu.Unlock()

	// Later count_tokens request must NOT slide ExpiresAt or bump pickSeq.
	clock.advance(30 * time.Second)
	if got := e.pick(ctReq); !got.Handled || got.AuthID != "a" {
		t.Fatalf("bound count_tokens pick: got %+v want a", got)
	}
	e.mu.Lock()
	if !e.sessions["\x00codex:sess-ct"].ExpiresAt.Equal(initialExp) || e.pickSeq != initialSeq {
		t.Fatalf("count_tokens refreshed binding or pickSeq: exp=%v (want %v) seq=%d (want %d)",
			e.sessions["\x00codex:sess-ct"].ExpiresAt, initialExp, e.pickSeq, initialSeq)
	}
	e.mu.Unlock()
}

func TestSessionAffinityDisabledByHostMetadata(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(2 * time.Hour)
	seedQuota(e, "a", 95, 95, future, testNow)
	seedQuota(e, "b", 85, 85, future, testNow)

	req := codexReq("a", "b")
	req.Options.Metadata = map[string]any{
		"canonical_session_id":   "codex:same-sess",
		"session_affinity_model": "",
	}
	if got := e.pick(req); !got.Handled || got.AuthID != "a" {
		t.Fatalf("pick 1: got %+v want a", got)
	}
	if got := e.pick(req); !got.Handled || got.AuthID != "b" {
		t.Fatalf("pick 2: got %+v want b", got)
	}
}

func TestLeaseExpiryAndPureHighestQuotaModes(t *testing.T) {
	t.Run("lease expiry restores highest quota", func(t *testing.T) {
		e, clock := newTestEngine(t, "session_lease_seconds: 60\nrefresh_seconds: 300\nfreshness_seconds: 600", nil)
		future := testNow.Add(2 * time.Hour)
		seedQuota(e, "a", 95, 95, future, testNow)
		seedQuota(e, "b", 85, 85, future, testNow)

		if got := e.pick(codexReq("a", "b")); got.AuthID != "a" {
			t.Fatalf("pick 1=%s want a", got.AuthID)
		}
		if got := e.pick(codexReq("a", "b")); got.AuthID != "b" {
			t.Fatalf("pick 2=%s want b", got.AuthID)
		}
		clock.advance(61 * time.Second)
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

	seedQuota(e, "healthy", 2, 2, future, testNow)
	if got := e.pick(codexReq("low", "healthy")); !got.Handled || got.AuthID != "low" {
		t.Fatalf("below-floor fallback failed: got %+v want low", got)
	}

	seedQuota(e, "low", 0, 0, future, testNow)
	seedQuota(e, "healthy", 0, 0, future, testNow)
	if got := e.pick(codexReq("low", "healthy")); got.Handled {
		t.Fatalf("all exhausted must delegate: got %+v", got)
	}
}

func TestPartialFailureAndExhaustedResilience(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(time.Hour)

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
	clock := newTestClock(testNow)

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
	e.now = clock.now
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

	clock.advance(21 * time.Second)
	if got := e.pick(codexReq("a")); got.Handled {
		t.Fatalf("expired window reset must invalidate cache: %+v", got)
	}
	waitIdle()
	if calls.Load() != 2 {
		t.Fatalf("expected immediate reset refresh; calls=%d want 2", calls.Load())
	}

	for i := 0; i < 50; i++ {
		e.pick(codexReq("a"))
	}
	waitIdle()
	if calls.Load() != 2 {
		t.Fatalf("refresh storm detected: calls=%d want 2", calls.Load())
	}
}

func TestPriorityProviderRecoveredStatusAndDuplicateCandidates(t *testing.T) {
	e, _ := newTestEngine(t, "", nil)
	future := testNow.Add(time.Hour)
	seedQuota(e, "low-prio", 100, 100, future, testNow)
	seedQuota(e, "high-prio", 20, 20, future, testNow)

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

	seedQuota(e, "high-prio", 0, 0, future, testNow)
	if got := e.pick(req); got.Handled {
		t.Fatalf("leaked to lower priority tier: %+v", got)
	}

	if e.pick(pluginapi.SchedulerPickRequest{
		Provider:   "claude",
		Candidates: []pluginapi.SchedulerAuthCandidate{{ID: "low-prio", Provider: "codex", Status: "active"}},
	}).Handled {
		t.Fatal("non-codex request must delegate")
	}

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

	// Recovered/partially-errored candidate (Status: "error") MUST remain eligible
	// and win when it has higher remaining quota; disabled and empty IDs are skipped.
	seedQuota(e, "disabled-acc", 100, 100, future, testNow)
	seedQuota(e, "recovered-err-acc", 95, 95, future, testNow)
	seedQuota(e, "active-acc", 50, 50, future, testNow)
	statusReq := pluginapi.SchedulerPickRequest{
		Provider: "codex",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "", Provider: "codex", Status: "active"},
			{ID: "disabled-acc", Provider: "codex", Status: "disabled"},
			{ID: "recovered-err-acc", Provider: "codex", Status: "error"},
			{ID: "active-acc", Provider: "codex", Status: "active"},
			{ID: "active-acc", Provider: "codex", Status: "active"},
		},
	}
	if got := e.pick(statusReq); !got.Handled || got.AuthID != "recovered-err-acc" {
		t.Fatalf("recovered error-status account starved: got %+v want recovered-err-acc", got)
	}

	allDisabled := pluginapi.SchedulerPickRequest{
		Provider: "codex",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{ID: "disabled-acc", Provider: "codex", Status: "disabled"},
			{ID: "", Provider: "codex", Status: "active"},
		},
	}
	if got := e.pick(allDisabled); got.Handled {
		t.Fatalf("all disabled/empty candidates must delegate: %+v", got)
	}
}

func TestFetchQuotaIncludesRecoveredUnavailableAndSkipsDisabled(t *testing.T) {
	future := testNow.Add(time.Hour)
	call := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			value = map[string]any{"files": []pluginapi.HostAuthFileEntry{
				{ID: "recovered", Provider: "codex", Status: "error", Unavailable: true, Disabled: false, AuthIndex: "idx-rec"},
				{ID: "disabled-flag", Provider: "codex", Disabled: true, AuthIndex: "idx-dis1"},
				{ID: "disabled-status", Provider: "codex", Status: "disabled", AuthIndex: "idx-dis2"},
			}}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			body := fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":10,"reset_at":%d}}}`, future.Unix())
			value = pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(body)}
		case pluginabi.MethodHostHTTPCancel:
			return nil
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	got := fetchQuota(context.Background(), call, "recovered", testNow)
	if !got.Valid || got.EffectiveRemaining != 90 {
		t.Fatalf("recovered Unavailable/Status=error account failed to fetch quota: %+v", got)
	}
	if fetchQuota(context.Background(), call, "disabled-flag", testNow).Valid {
		t.Fatal("disabled-flag account must not be fetched")
	}
	if fetchQuota(context.Background(), call, "disabled-status", testNow).Valid {
		t.Fatal("disabled-status account must not be fetched")
	}
}

func TestLookupHeaderDeterminismAndPrecedence(t *testing.T) {
	// Deterministic sorted key tie-breaking + skipping blank header values.
	headers := map[string][]string{
		"x-session-id": {"   ", "lower-val"},
		"X-Session-ID": {"", "upper-val"},
	}
	for i := 0; i < 50; i++ {
		if got := lookupHeader(headers, "X-Session-ID"); got != "upper-val" {
			t.Fatalf("non-deterministic lookupHeader: got %q want %q", got, "upper-val")
		}
	}

	// Verify X-Client-Request-Id and Session_id / Session-Id alias equivalence.
	reqUnderscore := codexReq("a")
	reqUnderscore.Options.Headers = map[string][]string{"Session_id": {"  ", "shared-id"}}
	reqHyphen := codexReq("a")
	reqHyphen.Options.Headers = map[string][]string{"Session-Id": {"shared-id"}}
	if extractSessionKey(reqUnderscore) != extractSessionKey(reqHyphen) {
		t.Fatalf("Session_id and Session-Id keys diverged: %q vs %q",
			extractSessionKey(reqUnderscore), extractSessionKey(reqHyphen))
	}

	reqClientID := codexReq("a")
	reqClientID.Options.Headers = map[string][]string{"X-Client-Request-Id": {"req-123"}}
	if got := extractSessionKey(reqClientID); got != "\x00hdr:x-client-request-id:req-123" {
		t.Fatalf("X-Client-Request-Id key=%q", got)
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
		"refresh_seconds: 181",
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

	// Comments-only YAML returns defaults.
	commentCfg, err := parseConfig([]byte("# default plugin settings\n# no overrides\n"))
	if err != nil {
		t.Fatalf("comments-only YAML rejected: %v", err)
	}
	if !commentCfg.Enabled || commentCfg.RefreshSeconds != 60 || commentCfg.SessionLeaseSeconds != 3600 {
		t.Fatalf("unexpected defaults for comments-only YAML: %+v", commentCfg)
	}

	// Host-owned CLIProxyAPI Plugin Store metadata (`store:`) is accepted cleanly.
	withStore := `
store:
  source: official-store
  package_id: codex-quota-spread
  installed_version: 0.1.0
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
	cfg, err := parseConfig([]byte(withStore))
	if err != nil {
		t.Fatalf("config with store metadata rejected: %v", err)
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

func TestLifecycleAndNonBlockingReconfigure(t *testing.T) {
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

	// Verify Reconfigure releases runtimeState.Lock before stopping old worker:
	// install a worker with a blocked in-flight fetch, trigger Reconfigure, and
	// confirm MethodSchedulerPick does NOT block while old worker is draining.
	started := make(chan struct{})
	releaseHTTP := make(chan struct{})
	cancelSeen := make(chan struct{})
	blockedCall := func(method string, req any, out any) error {
		var value any
		switch method {
		case pluginabi.MethodHostAuthList:
			value = map[string]any{"files": []pluginapi.HostAuthFileEntry{{ID: "a", Provider: "codex", AuthIndex: "idx"}}}
		case pluginabi.MethodHostAuthGet:
			value = pluginapi.HostAuthGetResponse{JSON: json.RawMessage(`{"access_token":"tok"}`)}
		case pluginabi.MethodHostHTTPOperationOpen:
			value = map[string]string{"operation_id": "op"}
		case pluginabi.MethodHostHTTPDo:
			close(started)
			<-releaseHTTP
			return context.Canceled
		case pluginabi.MethodHostHTTPCancel:
			select {
			case <-cancelSeen:
			default:
				close(cancelSeen)
			}
			return nil
		}
		raw, _ := json.Marshal(value)
		return json.Unmarshal(raw, out)
	}

	cfg, _ := parseConfig(nil)
	slowWorker := newEngine(cfg, blockedCall)
	runtimeState.Lock()
	old := runtimeState.worker
	runtimeState.worker = slowWorker
	runtimeState.Unlock()
	if old != nil {
		old.stop()
	}

	// Trigger background HTTP fetch on slowWorker.
	slowWorker.pick(codexReq("a"))
	<-started

	reconfigDone := make(chan error, 1)
	go func() {
		reconfigRaw, _ := json.Marshal(map[string]any{"config_yaml": []byte("enabled: false")})
		_, err := dispatch(pluginabi.MethodPluginReconfigure, reconfigRaw)
		reconfigDone <- err
	}()

	// Wait until slowWorker received cancel (meaning swap already happened and old.stop() is draining).
	select {
	case <-cancelSeen:
	case <-time.After(time.Second):
		t.Fatal("reconfigure did not cancel old worker")
	}

	// MethodSchedulerPick must return immediately without blocking on slowWorker's in-flight HTTP.
	pickDone := make(chan struct{})
	go func() {
		defer close(pickDone)
		reqRaw, _ := json.Marshal(codexReq("a"))
		_, _ = dispatch(pluginabi.MethodSchedulerPick, reqRaw)
	}()
	select {
	case <-pickDone:
	case <-time.After(500 * time.Millisecond):
		close(releaseHTTP)
		t.Fatal("MethodSchedulerPick blocked on Reconfigure draining old worker")
	}

	close(releaseHTTP)
	if err := <-reconfigDone; err != nil {
		t.Fatalf("valid reconfigure failed: %v", err)
	}
	if slowWorker.ctx.Err() == nil || runtimeState.worker.pick(codexReq("a")).Handled {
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
