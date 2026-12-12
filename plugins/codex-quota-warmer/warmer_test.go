package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestParseConfigYAMLAndDefaults(t *testing.T) {
	cfg, err := parseConfigYAML(nil)
	if err != nil {
		t.Fatalf("default config error: %v", err)
	}
	if !cfg.Enabled || !cfg.AutoWarmEnabled || cfg.Timezone != "Europe/Istanbul" || cfg.CheckIntervalMinutes != 5 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	// Host YAML may include extra keys like store metadata; parser must tolerate them cleanly.
	raw := []byte(`
enabled: true
priority: 10
model: gpt-5.4-mini
message: ping
timezone: Europe/Istanbul
auto_warm_enabled: true
check_interval_minutes: 10
active_hours_enabled: true
active_hours_start: "08:30"
active_hours_end: "22:00"
schedules:
  - "12:00"
  - "07:15"
  - "07:15"
account_mode: selected
selected_accounts:
  - acc-b
  - acc-a
store:
  version: "1.0.0"
`)
	cfg, err = parseConfigYAML(raw)
	if err != nil {
		t.Fatalf("parseConfigYAML failed: %v", err)
	}
	if cfg.Model != "gpt-5.4-mini" || cfg.Message != "ping" || cfg.CheckIntervalMinutes != 10 {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
	if len(cfg.Schedules) != 2 || cfg.Schedules[0] != "07:15" || cfg.Schedules[1] != "12:00" {
		t.Fatalf("schedules not deduplicated/sorted: %v", cfg.Schedules)
	}
	if !cfg.isAccountTargeted("acc-a") || cfg.isAccountTargeted("acc-c") {
		t.Fatalf("unexpected selected targeting behavior")
	}

	if _, err := parseConfigYAML([]byte("timezone: Invalid/Zone_Name")); err == nil {
		t.Fatal("expected error for invalid timezone")
	}
	if _, err := parseConfigYAML([]byte("schedules:\n  - '25:99'")); err == nil {
		t.Fatal("expected error for invalid schedule time")
	}
	if _, err := parseConfigYAML([]byte("check_interval_minutes: 0")); err == nil {
		t.Fatal("expected error for zero check_interval_minutes")
	}
}

func TestActiveHoursAndNextSchedule(t *testing.T) {
	cfg := defaultConfig()
	cfg.Timezone = "Europe/Istanbul" // UTC+3
	cfg.ActiveHoursEnabled = true
	cfg.ActiveHoursStart = "07:00"
	cfg.ActiveHoursEnd = "23:00"
	cfg.Schedules = []string{"07:00", "18:30"}

	loc := cfg.location()
	morning := time.Date(2026, 6, 15, 7, 30, 0, 0, loc)
	lateNight := time.Date(2026, 6, 15, 2, 15, 0, 0, loc)
	if !cfg.withinActiveHours(morning) {
		t.Fatal("expected 07:30 to be within 07:00-23:00")
	}
	if cfg.withinActiveHours(lateNight) {
		t.Fatal("expected 02:15 to be outside 07:00-23:00")
	}

	next := cfg.nextScheduleTime(morning)
	want := time.Date(2026, 6, 15, 18, 30, 0, 0, loc)
	if !next.Equal(want) {
		t.Fatalf("nextScheduleTime = %v, want %v", next, want)
	}

	// Overnight window wraparound (22:00 -> 06:00)
	cfg.ActiveHoursStart = "22:00"
	cfg.ActiveHoursEnd = "06:00"
	if !cfg.withinActiveHours(lateNight) {
		t.Fatal("expected 02:15 to be within overnight 22:00-06:00")
	}
	if cfg.withinActiveHours(morning) {
		t.Fatal("expected 07:30 to be outside overnight 22:00-06:00")
	}
}

func TestQuotaParsingAndWindowClassification(t *testing.T) {
	now := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	auth := pluginapi.HostAuthFileEntry{ID: "codex-1", Provider: "codex", AuthIndex: "idx-1"}
	cooldown := 20 * time.Minute

	// 1. Idle 5h window (used_percent == 0, reset_after_seconds == 18000)
	idleJSON := []byte(`{
		"plan_type": "plus",
		"rate_limit": {
			"allowed": true,
			"limit_reached": false,
			"primary_window": {"used_percent": 0, "limit_window_seconds": 18000, "reset_after_seconds": 18000},
			"secondary_window": {"used_percent": 22, "limit_window_seconds": 604800, "reset_after_seconds": 300000}
		}
	}`)
	snap, err := parseCodexUsagePayload(idleJSON, now)
	if err != nil || !snap.Valid || snap.PlanType != "plus" {
		t.Fatalf("parse idle failed: %+v, err=%v", snap, err)
	}
	if got := classifyWindowState(auth, &snap, time.Time{}, cooldown, now); got != windowStateIdle {
		t.Fatalf("state = %q, want %q", got, windowStateIdle)
	}
	// Right after warmup (within cooldown), classify as active to prevent double-warm.
	if got := classifyWindowState(auth, &snap, now.Add(-5*time.Minute), cooldown, now); got != windowStateActive {
		t.Fatalf("state during cooldown = %q, want %q", got, windowStateActive)
	}

	// 2. Active window with 0% used (sub-1% usage) but reset_after_seconds already counting down
	tickingJSON := []byte(`{
		"rate_limit": {
			"allowed": true,
			"primary_window": {"used_percent": 0, "limit_window_seconds": 18000, "reset_after_seconds": 16200},
			"secondary_window": {"used_percent": 15, "limit_window_seconds": 604800, "reset_after_seconds": 300000}
		}
	}`)
	snap, _ = parseCodexUsagePayload(tickingJSON, now)
	if got := classifyWindowState(auth, &snap, time.Time{}, cooldown, now); got != windowStateActive {
		t.Fatalf("ticking 0%% state = %q, want %q", got, windowStateActive)
	}

	// 3. Weekly exhausted
	weeklyFullJSON := []byte(`{
		"rate_limit": {
			"allowed": false,
			"limit_reached": true,
			"primary_window": {"used_percent": 0, "limit_window_seconds": 18000, "reset_after_seconds": 18000},
			"secondary_window": {"used_percent": 100, "limit_window_seconds": 604800, "reset_after_seconds": 200000}
		}
	}`)
	snap, _ = parseCodexUsagePayload(weeklyFullJSON, now)
	if got := classifyWindowState(auth, &snap, time.Time{}, cooldown, now); got != windowStateExhaustedWeekly {
		t.Fatalf("weekly full state = %q, want %q", got, windowStateExhaustedWeekly)
	}

	// 4. Stale cached active snapshot whose reset_at has already passed transitions back to idle
	pastReset := now.Add(-1 * time.Minute)
	expiredSnap := QuotaSnapshot{
		Valid:   true,
		Allowed: true,
		FiveHour: QuotaWindow{
			Present:          true,
			WindowSeconds:    18000,
			UsedPercent:      35,
			RemainingPercent: 65,
			ResetAt:          &pastReset,
		},
		Weekly: QuotaWindow{
			Present:          true,
			WindowSeconds:    604800,
			UsedPercent:      20,
			RemainingPercent: 80,
		},
	}
	if got := classifyWindowState(auth, &expiredSnap, time.Time{}, cooldown, now); got != windowStateIdle {
		t.Fatalf("expired 5h snapshot state = %q, want %q", got, windowStateIdle)
	}

	// 5. Response header fallback parsing
	hdr := http.Header{
		"X-Codex-Plan-Type":                    {"pro"},
		"X-Codex-Primary-Used-Percent":         {"2"},
		"X-Codex-Primary-Reset-After-Seconds":  {"17950"},
		"X-Codex-Secondary-Used-Percent":       {"10"},
		"X-Codex-Secondary-Reset-After-Seconds": {"500000"},
	}
	hdrSnap, ok := parseQuotaFromResponseHeaders(hdr, now)
	if !ok || hdrSnap.PlanType != "pro" || hdrSnap.FiveHour.UsedPercent != 2 || hdrSnap.Weekly.UsedPercent != 10 {
		t.Fatalf("unexpected header quota snapshot: ok=%v, snap=%+v", ok, hdrSnap)
	}
}

func TestModelResolution(t *testing.T) {
	if got := resolveWarmupModel("custom-model", []string{"gpt-5.4"}, nil); got != "custom-model" {
		t.Fatalf("got %q, want custom-model", got)
	}
	if got := resolveWarmupModel("", []string{"gpt-5.4", "gpt-5.4-mini", "gpt-5.3-codex"}, nil); got != "gpt-5.4-mini" {
		t.Fatalf("got %q, want gpt-5.4-mini", got)
	}
	if got := resolveWarmupModel("", []string{"gpt-5.5-unknown-mini", "gpt-5.5-heavy"}, nil); got != "gpt-5.5-unknown-mini" {
		t.Fatalf("got %q, want gpt-5.5-unknown-mini", got)
	}
	if got := resolveWarmupModel("", []string{"codex-auto-review", "gpt-image-2", "gpt-5.6-luna", "gpt-6-astra"}, nil); got != "gpt-5.6-luna" {
		t.Fatalf("got %q, want gpt-5.6-luna", got)
	}
	if filtered := filterTextWarmupModels([]string{"gpt-image-2", "gpt-6-sol", "gpt-image-2.6-flare"}); len(filtered) != 1 || filtered[0] != "gpt-6-sol" {
		t.Fatalf("unexpected filtered text models: %v", filtered)
	}
}

type mockHost struct {
	mu          sync.Mutex
	auths       []pluginapi.HostAuthFileEntry
	creds       map[string]string
	models      []pluginapi.HostAuthModels
	usageByTok  map[string]string
	executedIDs []string
	execModels  []string
	execErr     map[string]error
}

func (m *mockHost) call(method string, req any, resp any) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	rawReq, _ := json.Marshal(req)
	switch method {
	case pluginabi.MethodHostAuthList:
		b, _ := json.Marshal(map[string]any{"files": m.auths})
		return json.Unmarshal(b, resp)
	case pluginabi.MethodHostAuthGet:
		var r pluginapi.HostAuthGetRequest
		_ = json.Unmarshal(rawReq, &r)
		credJSON, ok := m.creds[r.AuthIndex]
		if !ok {
			return errors.New("credential not found")
		}
		b, _ := json.Marshal(pluginapi.HostAuthGetResponse{
			AuthIndex: r.AuthIndex,
			JSON:      json.RawMessage(credJSON),
		})
		return json.Unmarshal(b, resp)
	case pluginabi.MethodHostAuthModels:
		b, _ := json.Marshal(pluginapi.HostAuthModelsResponse{Credentials: m.models})
		return json.Unmarshal(b, resp)
	case pluginabi.MethodHostHTTPOperationOpen:
		b, _ := json.Marshal(map[string]string{"operation_id": "op-1"})
		return json.Unmarshal(b, resp)
	case pluginabi.MethodHostHTTPCancel, pluginabi.MethodHostLog:
		return nil
	case pluginabi.MethodHostHTTPDo:
		var r struct {
			Headers http.Header `json:"headers"`
		}
		_ = json.Unmarshal(rawReq, &r)
		tok := strings.TrimPrefix(r.Headers.Get("Authorization"), "Bearer ")
		body, ok := m.usageByTok[tok]
		if !ok {
			b, _ := json.Marshal(pluginapi.HTTPResponse{StatusCode: http.StatusUnauthorized, Body: []byte(`{"error":"unauth"}`)})
			return json.Unmarshal(b, resp)
		}
		b, _ := json.Marshal(pluginapi.HTTPResponse{StatusCode: http.StatusOK, Body: []byte(body)})
		return json.Unmarshal(b, resp)
	case pluginabi.MethodHostModelExecute:
		var r pluginapi.HostModelExecutionRequest
		_ = json.Unmarshal(rawReq, &r)
		if err := m.execErr[r.AuthID]; err != nil {
			return err
		}
		m.executedIDs = append(m.executedIDs, r.AuthID)
		m.execModels = append(m.execModels, r.Model)
		b, _ := json.Marshal(pluginapi.HostModelExecutionResponse{
			StatusCode: http.StatusOK,
			Headers: http.Header{
				"X-Codex-Primary-Used-Percent":        {"1"},
				"X-Codex-Primary-Reset-After-Seconds": {"17990"},
			},
			Body: []byte(`{"id":"resp_ok","status":"completed"}`),
		})
		return json.Unmarshal(b, resp)
	default:
		return errors.New("unexpected host call: " + method)
	}
}

func TestHybridEngineAutoScheduleManualAndManagement(t *testing.T) {
	host := &mockHost{
		auths: []pluginapi.HostAuthFileEntry{
			{ID: "idle-acc", AuthIndex: "idx-idle", Provider: "codex", Email: "idle@example.com"},
			{ID: "active-acc", AuthIndex: "idx-active", Provider: "codex", Email: "active@example.com"},
			{ID: "full-acc", AuthIndex: "idx-full", Provider: "codex", Email: "full@example.com"},
			{ID: "disabled-acc", AuthIndex: "idx-dis", Provider: "codex", Email: "dis@example.com", Disabled: true},
			{ID: "claude-acc", AuthIndex: "idx-cl", Provider: "claude", Email: "cl@example.com"},
		},
		creds: map[string]string{
			"idx-idle":   `{"access_token":"tok-idle","account_id":"acct-1"}`,
			"idx-active": `{"access_token":"tok-active","account_id":"acct-2"}`,
			"idx-full":   `{"access_token":"tok-full","account_id":"acct-3"}`,
			"idx-dis":    `{"access_token":"tok-dis"}`,
		},
		models: []pluginapi.HostAuthModels{
			{ID: "idle-acc", Provider: "codex", Models: []string{"gpt-5.4", "gpt-5.1-codex-mini"}},
			{ID: "active-acc", Provider: "codex", Models: []string{"gpt-5.4"}},
		},
		usageByTok: map[string]string{
			"tok-idle":   `{"plan_type":"plus","rate_limit":{"allowed":true,"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_after_seconds":18000},"secondary_window":{"used_percent":12,"limit_window_seconds":604800,"reset_after_seconds":400000}}}`,
			"tok-active": `{"plan_type":"pro","rate_limit":{"allowed":true,"primary_window":{"used_percent":14,"limit_window_seconds":18000,"reset_after_seconds":11000},"secondary_window":{"used_percent":30,"limit_window_seconds":604800,"reset_after_seconds":400000}}}`,
			"tok-full":   `{"plan_type":"plus","rate_limit":{"allowed":false,"limit_reached":true,"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_after_seconds":18000},"secondary_window":{"used_percent":100,"limit_window_seconds":604800,"reset_after_seconds":100000}}}`,
		},
		execErr: map[string]error{},
	}

	cfg := defaultConfig()
	cfg.StaggerSeconds = 0
	cfg.Schedules = []string{"09:00"}

	statePath := filepath.Join(t.TempDir(), "state.json")
	eng := newWarmerEngine(cfg, host.call, statePath)
	defer eng.stop()

	loc := cfg.location()
	fixedNow := time.Date(2026, 6, 15, 9, 0, 10, 0, loc)
	eng.mu.Lock()
	eng.now = func() time.Time { return fixedNow }
	eng.mu.Unlock()

	// Test management registration & resource serving.
	reg := eng.registerManagement(pluginapi.ManagementRegistrationRequest{
		ResourceBasePath: "/v0/resource/plugins/codex-quota-warmer",
	})
	if len(reg.Routes) != 5 || len(reg.Resources) != 2 {
		t.Fatalf("unexpected management registration: %+v", reg)
	}
	uiResp := eng.handleManagement(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/resource/plugins/codex-quota-warmer/ui",
	}, "")
	if uiResp.StatusCode != http.StatusOK || !strings.Contains(string(uiResp.Body), "Codex Quota Warmer") {
		t.Fatalf("unexpected UI response: status=%d len=%d", uiResp.StatusCode, len(uiResp.Body))
	}

	// Trigger schedule tick at 09:00: should warm ONLY idle-acc and skip active/full/disabled.
	eng.tick()
	host.mu.Lock()
	if len(host.executedIDs) != 1 || host.executedIDs[0] != "idle-acc" || host.execModels[0] != "gpt-5.1-codex-mini" {
		t.Fatalf("unexpected executed accounts/models: ids=%v models=%v", host.executedIDs, host.execModels)
	}
	host.mu.Unlock()

	// Second tick in the same minute must NOT re-fire schedule or re-warm idle-acc (cooldown + slot dedup).
	eng.tick()
	host.mu.Lock()
	if len(host.executedIDs) != 1 {
		t.Fatalf("expected no duplicate execution on second tick, got %v", host.executedIDs)
	}
	host.mu.Unlock()

	// Manual force warm on active-acc must execute even though window is active.
	warmResp := eng.handleManagement(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/codex-quota-warmer/warm",
		Body:   []byte(`{"auth_id":"active-acc","force":true}`),
	}, "cb-1")
	if warmResp.StatusCode != http.StatusOK {
		t.Fatalf("manual force warm failed: status=%d body=%s", warmResp.StatusCode, string(warmResp.Body))
	}
	host.mu.Lock()
	if len(host.executedIDs) != 2 || host.executedIDs[1] != "active-acc" {
		t.Fatalf("expected active-acc to be force warmed, got %v", host.executedIDs)
	}
	host.mu.Unlock()

	// GET status returns 4 Codex accounts (non-Codex claude-acc excluded).
	statusResp := eng.handleManagement(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/codex-quota-warmer/status",
		Query:  url.Values{},
	}, "")
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("status failed: %d %s", statusResp.StatusCode, string(statusResp.Body))
	}
	var parsedStatus StatusResponse
	if err := json.Unmarshal(statusResp.Body, &parsedStatus); err != nil {
		t.Fatalf("decode status failed: %v", err)
	}
	if parsedStatus.Counts.Total != 4 || len(parsedStatus.Accounts) != 4 {
		t.Fatalf("expected 4 Codex accounts, got counts=%+v len=%d", parsedStatus.Counts, len(parsedStatus.Accounts))
	}

	// Verify state persisted across reload.
	reloaded := newStateStore(statePath)
	if reloaded.lastWarmed("idle-acc").IsZero() || len(reloaded.getHistory()) == 0 {
		t.Fatalf("expected persisted state after reload, got history=%d", len(reloaded.getHistory()))
	}

	// Verify POST /config updates engine config.
	cfgResp := eng.handleManagement(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/codex-quota-warmer/config",
		Body:   []byte(`{"check_interval_minutes":15,"schedules":["07:30","13:00"]}`),
	}, "")
	if cfgResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /config failed: %d %s", cfgResp.StatusCode, string(cfgResp.Body))
	}
	if updated := eng.getConfig(); updated.CheckIntervalMinutes != 15 || len(updated.Schedules) != 2 {
		t.Fatalf("config not updated: %+v", updated)
	}

	// Verify POST /history/clear clears history.
	clearResp := eng.handleManagement(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/codex-quota-warmer/history/clear",
	}, "")
	if clearResp.StatusCode != http.StatusOK || len(eng.state.getHistory()) != 0 {
		t.Fatalf("history clear failed: status=%d remaining=%d", clearResp.StatusCode, len(eng.state.getHistory()))
	}
	_ = context.Background()
}
