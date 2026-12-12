package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const (
	codexQuotaURL          = "https://chatgpt.com/backend-api/wham/usage"
	codexQuotaUserAgent    = "codex-tui/0.154.0 (Mac OS 26.5.2; arm64) iTerm.app/3.6.11 (codex-tui; 0.154.0)"
	fiveHourWindowSeconds  = 18000
	weeklyWindowSeconds    = 604800
	idleWindowSlackSeconds = 120 // If reset_after_seconds < 18000-120, the 5h window is already counting down.
)

const (
	windowStateIdle            = "idle"
	windowStateActive          = "active"
	windowStateExhausted5h     = "exhausted_5h"
	windowStateExhaustedWeekly = "exhausted_weekly"
	windowStateDisabled        = "disabled"
	windowStateUnknown         = "unknown"
)

// QuotaWindow captures a normalized Codex quota window (5h or 7d).
type QuotaWindow struct {
	Present           bool       `json:"present"`
	WindowSeconds     int        `json:"window_seconds"`
	UsedPercent       float64    `json:"used_percent"`
	RemainingPercent  float64    `json:"remaining_percent"`
	ResetAt           *time.Time `json:"reset_at,omitempty"`
	ResetAfterSeconds int64      `json:"reset_after_seconds,omitempty"`
}

// QuotaSnapshot captures the parsed /wham/usage state for one Codex credential.
type QuotaSnapshot struct {
	FetchedAt     time.Time   `json:"fetched_at"`
	PlanType      string      `json:"plan_type,omitempty"`
	Allowed       bool        `json:"allowed"`
	LimitReached  bool        `json:"limit_reached"`
	FiveHour      QuotaWindow `json:"five_hour"`
	Weekly        QuotaWindow `json:"weekly"`
	Error         string      `json:"error,omitempty"`
	Valid         bool        `json:"valid"`
	HasOAuthToken bool        `json:"has_oauth_token"`
}

// AccountStatus is the dashboard view of one Codex credential.
type AccountStatus struct {
	ID            string         `json:"id"`
	AuthIndex     string         `json:"auth_index"`
	Name          string         `json:"name"`
	Label         string         `json:"label"`
	Email         string         `json:"email,omitempty"`
	AccountType   string         `json:"account_type,omitempty"`
	PlanType      string         `json:"plan_type,omitempty"`
	Status        string         `json:"status,omitempty"`
	Disabled      bool           `json:"disabled"`
	Unavailable   bool           `json:"unavailable"`
	Targeted      bool           `json:"targeted"`
	WindowState   string         `json:"window_state"`
	Warming       bool           `json:"warming"`
	Models        []string       `json:"models,omitempty"`
	Quota         *QuotaSnapshot `json:"quota,omitempty"`
	LastWarmedAt  *time.Time     `json:"last_warmed_at,omitempty"`
	CooldownUntil *time.Time     `json:"cooldown_until,omitempty"`
}

type hostCallFunc func(method string, req any, resp any) error

func listCodexAuths(call hostCallFunc) ([]pluginapi.HostAuthFileEntry, error) {
	if call == nil {
		return nil, errors.New("host callback unavailable")
	}
	var list struct {
		Files []pluginapi.HostAuthFileEntry `json:"files"`
	}
	if err := call(pluginabi.MethodHostAuthList, struct{}{}, &list); err != nil {
		return nil, err
	}
	out := make([]pluginapi.HostAuthFileEntry, 0, len(list.Files))
	for _, entry := range list.Files {
		if !isCodexAuth(entry) {
			continue
		}
		if strings.TrimSpace(entry.ID) == "" {
			continue
		}
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool {
		li := strings.ToLower(accountDisplayLabel(out[i]))
		lj := strings.ToLower(accountDisplayLabel(out[j]))
		if li != lj {
			return li < lj
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func isCodexAuth(entry pluginapi.HostAuthFileEntry) bool {
	if strings.EqualFold(strings.TrimSpace(entry.Provider), "codex") {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(entry.Type), "codex") {
		return true
	}
	return false
}

func accountDisplayLabel(entry pluginapi.HostAuthFileEntry) string {
	for _, candidate := range []string{entry.Email, entry.Label, entry.Account, entry.Name, entry.ID} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return entry.ID
}

func listCodexModels(call hostCallFunc) (map[string][]string, []string) {
	byAuth := make(map[string][]string)
	allSet := make(map[string]struct{})
	if call == nil {
		return byAuth, nil
	}
	var resp pluginapi.HostAuthModelsResponse
	if err := call(pluginabi.MethodHostAuthModels, pluginapi.HostAuthModelsRequest{}, &resp); err != nil {
		return byAuth, nil
	}
	for _, cred := range resp.Credentials {
		if !strings.EqualFold(strings.TrimSpace(cred.Provider), "codex") {
			continue
		}
		models := filterTextWarmupModels(uniqueSortedTrimmed(cred.Models))
		byAuth[cred.ID] = models
		for _, m := range models {
			allSet[m] = struct{}{}
		}
	}
	all := make([]string, 0, len(allSet))
	for m := range allSet {
		all = append(all, m)
	}
	sort.Strings(all)
	return byAuth, all
}

func fetchCodexQuota(ctx context.Context, call hostCallFunc, auth pluginapi.HostAuthFileEntry, now time.Time) QuotaSnapshot {
	snap := QuotaSnapshot{
		FetchedAt: now,
		Allowed:   true,
	}
	if call == nil {
		snap.Error = "host callback unavailable"
		return snap
	}
	if auth.Disabled || auth.Unavailable {
		snap.Error = "account disabled or unavailable"
		return snap
	}
	if strings.TrimSpace(auth.AuthIndex) == "" {
		snap.Error = "missing auth_index"
		return snap
	}

	var cred pluginapi.HostAuthGetResponse
	if err := call(pluginabi.MethodHostAuthGet, pluginapi.HostAuthGetRequest{AuthIndex: auth.AuthIndex}, &cred); err != nil {
		snap.Error = fmt.Sprintf("read credential failed: %v", err)
		return snap
	}
	var secret struct {
		AccessToken      string `json:"access_token"`
		AccountID        string `json:"account_id"`
		ChatGPTAccountID string `json:"chatgpt_account_id"`
	}
	if err := json.Unmarshal(cred.JSON, &secret); err != nil {
		snap.Error = "invalid credential JSON"
		return snap
	}
	token := strings.TrimSpace(secret.AccessToken)
	if token == "" {
		snap.HasOAuthToken = false
		snap.Error = "no OAuth access_token (API key credential)"
		return snap
	}
	snap.HasOAuthToken = true

	headers := http.Header{
		"Authorization": {"Bearer " + token},
		"Accept":        {"application/json"},
		"Content-Type":  {"application/json"},
		"User-Agent":    {codexQuotaUserAgent},
	}
	accountID := strings.TrimSpace(secret.AccountID)
	if accountID == "" {
		accountID = strings.TrimSpace(secret.ChatGPTAccountID)
	}
	if accountID != "" {
		headers.Set("Chatgpt-Account-Id", accountID)
	}

	body, statusCode, err := hostHTTPGet(ctx, call, codexQuotaURL, headers)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	if statusCode != http.StatusOK {
		snap.Error = fmt.Sprintf("quota HTTP %d", statusCode)
		return snap
	}
	parsed, err := parseCodexUsagePayload(body, now)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	parsed.HasOAuthToken = true
	return parsed
}

func hostHTTPGet(ctx context.Context, call hostCallFunc, targetURL string, headers http.Header) ([]byte, int, error) {
	if ctx.Err() != nil {
		return nil, 0, ctx.Err()
	}
	var op struct {
		ID string `json:"operation_id"`
	}
	if err := call(pluginabi.MethodHostHTTPOperationOpen, struct{}{}, &op); err != nil {
		return nil, 0, fmt.Errorf("open HTTP operation: %w", err)
	}
	if op.ID == "" {
		return nil, 0, errors.New("host returned empty HTTP operation_id")
	}

	finished := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		select {
		case <-ctx.Done():
			_ = call(pluginabi.MethodHostHTTPCancel, map[string]string{"operation_id": op.ID}, nil)
		case <-finished:
		}
	}()
	defer func() {
		close(finished)
		<-joined
	}()

	var resp pluginapi.HTTPResponse
	err := call(pluginabi.MethodHostHTTPDo, map[string]any{
		"operation_id": op.ID,
		"method":       http.MethodGet,
		"url":          targetURL,
		"headers":      headers,
	}, &resp)
	if err != nil {
		return nil, 0, err
	}
	if ctx.Err() != nil {
		return nil, resp.StatusCode, ctx.Err()
	}
	if len(resp.Body) > 2<<20 {
		return nil, resp.StatusCode, errors.New("quota response body too large")
	}
	return resp.Body, resp.StatusCode, nil
}

func parseCodexUsagePayload(raw []byte, now time.Time) (QuotaSnapshot, error) {
	snap := QuotaSnapshot{
		FetchedAt: now,
		Allowed:   true,
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return snap, fmt.Errorf("decode usage JSON: %w", err)
	}

	snap.PlanType = firstJSONString(root, "plan_type", "planType")

	rateLimitRaw := firstJSONRaw(root, "rate_limit", "rateLimit")
	if len(rateLimitRaw) == 0 {
		snap.Valid = true
		return snap, nil
	}

	var rl map[string]json.RawMessage
	if err := json.Unmarshal(rateLimitRaw, &rl); err != nil {
		return snap, fmt.Errorf("decode rate_limit: %w", err)
	}
	if allowed, ok := firstJSONBool(rl, "allowed"); ok {
		snap.Allowed = allowed
	}
	if reached, ok := firstJSONBool(rl, "limit_reached", "limitReached"); ok {
		snap.LimitReached = reached
	}

	primaryRaw := firstJSONRaw(rl, "primary_window", "primaryWindow")
	secondaryRaw := firstJSONRaw(rl, "secondary_window", "secondaryWindow")

	assignWindow := func(rawWin json.RawMessage, isPrimary bool) {
		if len(rawWin) == 0 || string(rawWin) == "null" {
			return
		}
		w, ok := parseCodexWindow(rawWin, now)
		if !ok {
			return
		}
		switch {
		case w.WindowSeconds == fiveHourWindowSeconds:
			snap.FiveHour = w
		case w.WindowSeconds == weeklyWindowSeconds:
			snap.Weekly = w
		case isPrimary && !snap.FiveHour.Present:
			snap.FiveHour = w
		case !isPrimary && !snap.Weekly.Present:
			snap.Weekly = w
		}
	}

	assignWindow(primaryRaw, true)
	assignWindow(secondaryRaw, false)
	snap.Valid = true
	return snap, nil
}

func parseCodexWindow(raw json.RawMessage, now time.Time) (QuotaWindow, bool) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || len(m) == 0 {
		return QuotaWindow{}, false
	}
	var w QuotaWindow
	w.Present = true

	if dur, ok := firstJSONFloat(m, "limit_window_seconds", "limitWindowSeconds"); ok && dur > 0 {
		w.WindowSeconds = int(math.Round(dur))
	}
	if used, ok := firstJSONFloat(m, "used_percent", "usedPercent"); ok {
		w.UsedPercent = clampPercent(used)
	}
	w.RemainingPercent = clampPercent(100 - w.UsedPercent)

	resetAtRaw := firstJSONRaw(m, "reset_at", "resetAt")
	var resetAt time.Time
	if len(resetAtRaw) > 0 && string(resetAtRaw) != "null" {
		resetAt = parseFlexibleTimestamp(resetAtRaw)
	}

	resetAfterSec := int64(0)
	if sec, ok := firstJSONFloat(m, "reset_after_seconds", "resetAfterSeconds"); ok && sec > 0 {
		resetAfterSec = int64(math.Round(sec))
	}

	if resetAt.IsZero() && resetAfterSec > 0 {
		resetAt = now.Add(time.Duration(resetAfterSec) * time.Second)
	}
	if !resetAt.IsZero() {
		ts := resetAt.UTC()
		w.ResetAt = &ts
		if resetAfterSec == 0 {
			if diff := int64(math.Round(resetAt.Sub(now).Seconds())); diff > 0 {
				resetAfterSec = diff
			}
		}
	}
	w.ResetAfterSeconds = resetAfterSec
	return w, true
}

func parseQuotaFromResponseHeaders(headers http.Header, now time.Time) (QuotaSnapshot, bool) {
	if len(headers) == 0 {
		return QuotaSnapshot{}, false
	}
	snap := QuotaSnapshot{
		FetchedAt:     now,
		Allowed:       true,
		HasOAuthToken: true,
		PlanType:      strings.TrimSpace(headers.Get("X-Codex-Plan-Type")),
	}
	hasData := false

	parseHeaderFloat := func(name string) (float64, bool) {
		val := strings.TrimSpace(headers.Get(name))
		if val == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(val, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	}

	if used, ok := parseHeaderFloat("X-Codex-Primary-Used-Percent"); ok {
		hasData = true
		w := QuotaWindow{
			Present:          true,
			WindowSeconds:    fiveHourWindowSeconds,
			UsedPercent:      clampPercent(used),
			RemainingPercent: clampPercent(100 - used),
		}
		if winMin, okMin := parseHeaderFloat("X-Codex-Primary-Window-Minutes"); okMin && winMin > 0 {
			w.WindowSeconds = int(math.Round(winMin * 60))
		}
		if afterSec, okAfter := parseHeaderFloat("X-Codex-Primary-Reset-After-Seconds"); okAfter && afterSec > 0 {
			w.ResetAfterSeconds = int64(math.Round(afterSec))
			ts := now.Add(time.Duration(w.ResetAfterSeconds) * time.Second).UTC()
			w.ResetAt = &ts
		}
		snap.FiveHour = w
	}

	if used, ok := parseHeaderFloat("X-Codex-Secondary-Used-Percent"); ok {
		hasData = true
		w := QuotaWindow{
			Present:          true,
			WindowSeconds:    weeklyWindowSeconds,
			UsedPercent:      clampPercent(used),
			RemainingPercent: clampPercent(100 - used),
		}
		if winMin, okMin := parseHeaderFloat("X-Codex-Secondary-Window-Minutes"); okMin && winMin > 0 {
			w.WindowSeconds = int(math.Round(winMin * 60))
		}
		if afterSec, okAfter := parseHeaderFloat("X-Codex-Secondary-Reset-After-Seconds"); okAfter && afterSec > 0 {
			w.ResetAfterSeconds = int64(math.Round(afterSec))
			ts := now.Add(time.Duration(w.ResetAfterSeconds) * time.Second).UTC()
			w.ResetAt = &ts
		}
		snap.Weekly = w
	}

	if !hasData {
		return QuotaSnapshot{}, false
	}
	if snap.FiveHour.Present && snap.FiveHour.UsedPercent >= 100 {
		snap.LimitReached = true
		snap.Allowed = false
	}
	if snap.Weekly.Present && snap.Weekly.UsedPercent >= 100 {
		snap.LimitReached = true
		snap.Allowed = false
	}
	snap.Valid = true
	return snap, true
}

// classifyWindowState determines the operational 5h window state of a Codex account.
func classifyWindowState(auth pluginapi.HostAuthFileEntry, snap *QuotaSnapshot, lastWarmed time.Time, cooldown time.Duration, now time.Time) string {
	if auth.Disabled || auth.Unavailable {
		return windowStateDisabled
	}
	if snap == nil || !snap.Valid {
		return windowStateUnknown
	}
	fiveHourExpired := snap.FiveHour.Present && snap.FiveHour.ResetAt != nil && !snap.FiveHour.ResetAt.After(now)
	weeklyExpired := snap.Weekly.Present && snap.Weekly.ResetAt != nil && !snap.Weekly.ResetAt.After(now)

	if snap.Weekly.Present && !weeklyExpired && snap.Weekly.UsedPercent >= 100 {
		return windowStateExhaustedWeekly
	}
	if snap.FiveHour.Present && !fiveHourExpired && snap.FiveHour.UsedPercent >= 100 {
		return windowStateExhausted5h
	}
	if (snap.LimitReached || !snap.Allowed) && !fiveHourExpired {
		if snap.Weekly.Present && !weeklyExpired && snap.Weekly.UsedPercent >= 99 {
			return windowStateExhaustedWeekly
		}
		return windowStateExhausted5h
	}

	if snap.FiveHour.Present && !fiveHourExpired {
		if snap.FiveHour.UsedPercent > 0 {
			return windowStateActive
		}
		// Even if used_percent rounds to 0%, a ticking reset_after_seconds noticeably below 5h means the window is active.
		winLen := snap.FiveHour.WindowSeconds
		if winLen <= 0 {
			winLen = fiveHourWindowSeconds
		}
		remaining := snap.FiveHour.ResetAfterSeconds
		if snap.FiveHour.ResetAt != nil {
			if diff := int64(math.Round(snap.FiveHour.ResetAt.Sub(now).Seconds())); diff > 0 {
				remaining = diff
			} else {
				remaining = 0
			}
		}
		if remaining > 0 && remaining < int64(winLen-idleWindowSlackSeconds) {
			return windowStateActive
		}
	}

	// Guard right after our own warmup while upstream usage telemetry catches up.
	if !lastWarmed.IsZero() && now.Sub(lastWarmed) < cooldown {
		return windowStateActive
	}
	return windowStateIdle
}

func clampPercent(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return math.Round(v*10) / 10
}

func parseFlexibleTimestamp(raw json.RawMessage) time.Time {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		text = strings.TrimSpace(text)
		if text == "" {
			return time.Time{}
		}
		if ts, err := time.Parse(time.RFC3339Nano, text); err == nil {
			return ts
		}
	} else {
		text = strings.TrimSpace(string(raw))
	}
	num, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num <= 0 {
		return time.Time{}
	}
	if num >= 1e12 {
		num /= 1000
	}
	if num < 1e9 || num > 1e11 {
		return time.Time{}
	}
	sec, frac := math.Modf(num)
	return time.Unix(int64(sec), int64(frac*1e9))
}

func firstJSONRaw(m map[string]json.RawMessage, keys ...string) json.RawMessage {
	for _, k := range keys {
		if v, ok := m[k]; ok && len(v) > 0 && string(v) != "null" {
			return v
		}
	}
	return nil
}

func firstJSONString(m map[string]json.RawMessage, keys ...string) string {
	raw := firstJSONRaw(m, keys...)
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func firstJSONBool(m map[string]json.RawMessage, keys ...string) (bool, bool) {
	raw := firstJSONRaw(m, keys...)
	if len(raw) == 0 {
		return false, false
	}
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		return b, true
	}
	return false, false
}

func firstJSONFloat(m map[string]json.RawMessage, keys ...string) (float64, bool) {
	raw := firstJSONRaw(m, keys...)
	if len(raw) == 0 {
		return 0, false
	}
	var f float64
	if json.Unmarshal(raw, &f) == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		return f, true
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0) {
			return parsed, true
		}
	}
	return 0, false
}
