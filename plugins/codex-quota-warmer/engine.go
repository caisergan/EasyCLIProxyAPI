package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const (
	schedulerTickInterval  = 15 * time.Second
	initialStartupDelay    = 5 * time.Second
	defaultFallbackModel   = "gpt-5.1-codex-mini"
	postWarmRefreshDelay   = 1200 * time.Millisecond
	quotaAutoStaleMaxAge   = 45 * time.Second
	warmupMinOutputTokens  = 16
)

var preferredAutoModels = []string{
	"gpt-5.1-codex-mini",
	"gpt-5.4-mini",
	"gpt-5-codex-mini",
	"codex-mini-latest",
	"gpt-5.3-codex-spark",
	"gpt-5.6-luna",
	"gpt-6-luna",
	"gpt-5.6-sol",
	"gpt-6-sol",
	"gpt-5.3-codex",
	"gpt-5.2-codex",
	"gpt-5.1-codex",
	"gpt-5-codex",
	"gpt-5.4",
}

// WarmupRunSummary summarizes a manual, scheduled, or automatic warmup run.
type WarmupRunSummary struct {
	Trigger string        `json:"trigger"`
	Warmed  int           `json:"warmed"`
	Skipped int           `json:"skipped"`
	Failed  int           `json:"failed"`
	Events  []WarmupEvent `json:"events"`
}

// StatusResponse is returned by GET /v0/management/codex-quota-warmer/status.
type StatusResponse struct {
	PluginID            string          `json:"plugin_id"`
	PluginName          string          `json:"plugin_name"`
	Version             string          `json:"version"`
	Now                 time.Time       `json:"now"`
	ServerTimezone      string          `json:"server_timezone"`
	WithinActiveHours   bool            `json:"within_active_hours"`
	NextAutoCheckAt     *time.Time      `json:"next_auto_check_at,omitempty"`
	NextScheduleAt      *time.Time      `json:"next_schedule_at,omitempty"`
	LastAutoCheckAt     *time.Time      `json:"last_auto_check_at,omitempty"`
	Config              Config          `json:"config"`
	AvailableModels     []string        `json:"available_models"`
	DefaultAutoModel    string          `json:"default_auto_model"`
	Accounts            []AccountStatus `json:"accounts"`
	History             []WarmupEvent   `json:"history"`
	Counts              StatusCounts    `json:"counts"`
	Refreshing          bool            `json:"refreshing"`
}

type StatusCounts struct {
	Total           int `json:"total"`
	Targeted        int `json:"targeted"`
	Idle            int `json:"idle"`
	Active          int `json:"active"`
	Exhausted       int `json:"exhausted"`
	Disabled        int `json:"disabled"`
	Unknown         int `json:"unknown"`
}

type warmerEngine struct {
	mu               sync.Mutex
	cfg              Config
	call             hostCallFunc
	state            *stateStore
	quotas           map[string]QuotaSnapshot
	inFlight         map[string]bool
	refreshing       bool
	lastAutoCheck    time.Time
	nextAutoCheck    time.Time
	resourceBasePath string
	pluginID         string
	eventSeq         atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	now    func() time.Time
}

func newWarmerEngine(cfg Config, call hostCallFunc, statePath string) *warmerEngine {
	ctx, cancel := context.WithCancel(context.Background())
	nowFn := time.Now
	e := &warmerEngine{
		cfg:      cfg,
		call:     call,
		state:    newStateStore(statePath),
		quotas:   make(map[string]QuotaSnapshot),
		inFlight: make(map[string]bool),
		pluginID: pluginID,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		now:      nowFn,
	}
	e.nextAutoCheck = nowFn().Add(initialStartupDelay)
	go e.loop()
	return e
}

func (e *warmerEngine) stop() {
	e.cancel()
	<-e.done
}

func (e *warmerEngine) setResourceContext(id, resourceBase string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if strings.TrimSpace(id) != "" {
		e.pluginID = strings.TrimSpace(id)
	}
	if strings.TrimSpace(resourceBase) != "" {
		e.resourceBasePath = strings.TrimRight(strings.TrimSpace(resourceBase), "/")
	}
}

func (e *warmerEngine) getResourceBasePath() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.resourceBasePath != "" {
		return e.resourceBasePath
	}
	return "/v0/resource/plugins/" + e.pluginID
}

func (e *warmerEngine) getPluginID() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pluginID != "" {
		return e.pluginID
	}
	return pluginID
}

func (e *warmerEngine) getConfig() Config {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cfg.clone()
}

func (e *warmerEngine) updateConfig(next Config) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cfg = next.clone()
	if next.Enabled && next.AutoWarmEnabled {
		interval := time.Duration(next.CheckIntervalMinutes) * time.Minute
		now := e.now()
		if e.lastAutoCheck.IsZero() {
			e.nextAutoCheck = now.Add(initialStartupDelay)
		} else {
			candidate := e.lastAutoCheck.Add(interval)
			if candidate.Before(now) {
				candidate = now
			}
			e.nextAutoCheck = candidate
		}
	} else {
		e.nextAutoCheck = time.Time{}
	}
}

func (e *warmerEngine) loop() {
	defer close(e.done)

	startTimer := time.NewTimer(initialStartupDelay)
	select {
	case <-e.ctx.Done():
		startTimer.Stop()
		return
	case <-startTimer.C:
	}

	e.tick()

	ticker := time.NewTicker(schedulerTickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			e.tick()
		}
	}
}

func (e *warmerEngine) tick() {
	cfg := e.getConfig()
	if !cfg.Enabled || e.ctx.Err() != nil {
		return
	}
	now := e.now()

	// 1. Check fixed daily schedules in configured timezone.
	localNow := now.In(cfg.location())
	clockHHMM := localNow.Format("15:04")
	dayKey := localNow.Format("2006-01-02")
	for _, slot := range cfg.Schedules {
		if slot != clockHHMM {
			continue
		}
		if e.state.scheduleSlotFired(slot, dayKey) {
			continue
		}
		e.state.markScheduleSlotFired(slot, dayKey)
		e.hostLog("info", "triggered scheduled codex quota warmup", map[string]any{
			"plugin":   e.getPluginID(),
			"schedule": slot,
			"timezone": cfg.Timezone,
		})
		e.runWarmBatch(e.ctx, "schedule", "", false, "")
	}

	// 2. Check smart auto-warm interval.
	if !cfg.AutoWarmEnabled {
		return
	}
	interval := time.Duration(cfg.CheckIntervalMinutes) * time.Minute
	e.mu.Lock()
	due := e.nextAutoCheck.IsZero() || !now.Before(e.nextAutoCheck)
	if due {
		e.lastAutoCheck = now
		e.nextAutoCheck = now.Add(interval)
	}
	e.mu.Unlock()
	if !due {
		return
	}
	if !cfg.withinActiveHours(now) {
		return
	}
	e.runWarmBatch(e.ctx, "auto", "", false, "")
}

func (e *warmerEngine) hostLog(level, message string, fields map[string]any) {
	if e.call == nil {
		return
	}
	_ = e.call(pluginabi.MethodHostLog, map[string]any{
		"level":   level,
		"message": message,
		"fields":  fields,
	}, nil)
}

func (e *warmerEngine) nextEventID() string {
	seq := e.eventSeq.Add(1)
	return fmt.Sprintf("ev-%d-%d", e.now().UnixMilli(), seq)
}

// refreshQuotas fetches fresh /wham/usage snapshots for all Codex accounts (or one specific authID).
func (e *warmerEngine) refreshQuotas(ctx context.Context, targetAuthID string) error {
	auths, err := listCodexAuths(e.call)
	if err != nil {
		return err
	}
	cfg := e.getConfig()
	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second

	e.mu.Lock()
	e.refreshing = true
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.refreshing = false
		e.mu.Unlock()
	}()

	var targets []pluginapi.HostAuthFileEntry
	for _, a := range auths {
		if targetAuthID != "" && a.ID != targetAuthID {
			continue
		}
		targets = append(targets, a)
	}

	// Fetch concurrently with a small bound (4) so dashboards refresh quickly without flooding upstream.
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for _, auth := range targets {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(a pluginapi.HostAuthFileEntry) {
			defer wg.Done()
			defer func() { <-sem }()
			reqCtx, cancel := context.WithTimeout(ctx, timeout)
			snap := fetchCodexQuota(reqCtx, e.call, a, e.now())
			cancel()
			e.mu.Lock()
			e.quotas[a.ID] = snap
			e.mu.Unlock()
		}(auth)
	}
	wg.Wait()
	return nil
}

// buildStatus compiles the full dashboard snapshot (without blocking on network unless quotas have never been fetched).
func (e *warmerEngine) buildStatus(ctx context.Context, refreshIfEmpty bool) (StatusResponse, error) {
	auths, err := listCodexAuths(e.call)
	if err != nil {
		return StatusResponse{}, err
	}

	if refreshIfEmpty && len(auths) > 0 {
		e.mu.Lock()
		hasAny := len(e.quotas) > 0
		e.mu.Unlock()
		if !hasAny {
			_ = e.refreshQuotas(ctx, "")
		}
	}

	modelsByAuth, allModels := listCodexModels(e.call)
	cfg := e.getConfig()
	now := e.now()
	cooldown := time.Duration(cfg.CooldownMinutes) * time.Minute
	lastWarmedMap := e.state.lastWarmedSnapshot()

	e.mu.Lock()
	quotasCopy := make(map[string]QuotaSnapshot, len(e.quotas))
	for k, v := range e.quotas {
		quotasCopy[k] = v
	}
	inFlightCopy := make(map[string]bool, len(e.inFlight))
	for k, v := range e.inFlight {
		inFlightCopy[k] = v
	}
	lastAuto := e.lastAutoCheck
	nextAuto := e.nextAutoCheck
	refreshing := e.refreshing
	id := e.pluginID
	e.mu.Unlock()

	accounts := make([]AccountStatus, 0, len(auths))
	var counts StatusCounts
	counts.Total = len(auths)

	for _, auth := range auths {
		targeted := cfg.isAccountTargeted(auth.ID)
		if targeted {
			counts.Targeted++
		}
		var snapPtr *QuotaSnapshot
		if snap, ok := quotasCopy[auth.ID]; ok {
			copySnap := snap
			snapPtr = &copySnap
		}
		lw := lastWarmedMap[auth.ID]
		winState := classifyWindowState(auth, snapPtr, lw, cooldown, now)
		switch winState {
		case windowStateIdle:
			counts.Idle++
		case windowStateActive:
			counts.Active++
		case windowStateExhausted5h, windowStateExhaustedWeekly:
			counts.Exhausted++
		case windowStateDisabled:
			counts.Disabled++
		default:
			counts.Unknown++
		}

		acc := AccountStatus{
			ID:          auth.ID,
			AuthIndex:   auth.AuthIndex,
			Name:        auth.Name,
			Label:       accountDisplayLabel(auth),
			Email:       auth.Email,
			AccountType: auth.AccountType,
			Status:      auth.Status,
			Disabled:    auth.Disabled,
			Unavailable: auth.Unavailable,
			Targeted:    targeted,
			WindowState: winState,
			Warming:     inFlightCopy[auth.ID],
			Models:      modelsByAuth[auth.ID],
			Quota:       snapPtr,
		}
		if snapPtr != nil && snapPtr.PlanType != "" {
			acc.PlanType = snapPtr.PlanType
		}
		if !lw.IsZero() {
			t := lw.UTC()
			acc.LastWarmedAt = &t
			if cd := lw.Add(cooldown); cd.After(now) {
				cdUTC := cd.UTC()
				acc.CooldownUntil = &cdUTC
			}
		}
		accounts = append(accounts, acc)
	}

	resp := StatusResponse{
		PluginID:          id,
		PluginName:        pluginName,
		Version:           pluginVersion,
		Now:               now.UTC(),
		ServerTimezone:    cfg.Timezone,
		WithinActiveHours: cfg.withinActiveHours(now),
		Config:            cfg,
		AvailableModels:   allModels,
		DefaultAutoModel:  pickPreferredModel(allModels),
		Accounts:          accounts,
		History:           e.state.getHistory(),
		Counts:            counts,
		Refreshing:        refreshing,
	}
	if !lastAuto.IsZero() {
		t := lastAuto.UTC()
		resp.LastAutoCheckAt = &t
	}
	if cfg.Enabled && cfg.AutoWarmEnabled && !nextAuto.IsZero() {
		t := nextAuto.UTC()
		resp.NextAutoCheckAt = &t
	}
	if cfg.Enabled {
		if nextSched := cfg.nextScheduleTime(now); !nextSched.IsZero() {
			t := nextSched.UTC()
			resp.NextScheduleAt = &t
		}
	}
	return resp, nil
}

// runWarmBatch evaluates and warms either one specific authID or all targeted Codex accounts.
func (e *warmerEngine) runWarmBatch(ctx context.Context, trigger, targetAuthID string, force bool, callbackID string) WarmupRunSummary {
	summary := WarmupRunSummary{
		Trigger: trigger,
		Events:  make([]WarmupEvent, 0),
	}
	auths, err := listCodexAuths(e.call)
	if err != nil {
		e.hostLog("warn", "codex quota warmer failed to list auths", map[string]any{"error": err.Error()})
		return summary
	}

	cfg := e.getConfig()
	modelsByAuth, allModels := listCodexModels(e.call)

	var candidates []pluginapi.HostAuthFileEntry
	for _, auth := range auths {
		if targetAuthID != "" {
			if auth.ID == targetAuthID {
				candidates = append(candidates, auth)
			}
			continue
		}
		if !cfg.isAccountTargeted(auth.ID) {
			continue
		}
		candidates = append(candidates, auth)
	}

	warmedSent := 0
	for _, auth := range candidates {
		if ctx.Err() != nil {
			break
		}
		if warmedSent > 0 && cfg.StaggerSeconds > 0 {
			select {
			case <-ctx.Done():
				return summary
			case <-time.After(time.Duration(cfg.StaggerSeconds) * time.Second):
			}
		}

		ev, sent := e.evaluateAndWarmAccount(ctx, cfg, auth, modelsByAuth[auth.ID], allModels, trigger, force, callbackID)
		if sent {
			warmedSent++
		}
		switch ev.Outcome {
		case "warmed":
			summary.Warmed++
		case "failed":
			summary.Failed++
		case "skipped":
			summary.Skipped++
		}
		// Keep auto-check history clean: only persist skipped events for manual/schedule triggers.
		if ev.Outcome != "skipped" || trigger != "auto" {
			e.state.appendEvent(ev)
		}
		summary.Events = append(summary.Events, ev)
	}

	return summary
}

func (e *warmerEngine) evaluateAndWarmAccount(
	ctx context.Context,
	cfg Config,
	auth pluginapi.HostAuthFileEntry,
	authModels []string,
	allModels []string,
	trigger string,
	force bool,
	callbackID string,
) (WarmupEvent, bool) {
	now := e.now()
	label := accountDisplayLabel(auth)
	baseEv := WarmupEvent{
		ID:        e.nextEventID(),
		Timestamp: now.UTC(),
		Trigger:   trigger,
		AuthID:    auth.ID,
		Label:     label,
	}

	if auth.Disabled || auth.Unavailable {
		baseEv.Outcome = "skipped"
		baseEv.Reason = "account_disabled"
		return baseEv, false
	}

	// Acquire per-account in-flight lock.
	e.mu.Lock()
	if e.inFlight[auth.ID] {
		e.mu.Unlock()
		baseEv.Outcome = "skipped"
		baseEv.Reason = "already_running"
		return baseEv, false
	}
	e.inFlight[auth.ID] = true
	cachedSnap, hasCached := e.quotas[auth.ID]
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		delete(e.inFlight, auth.ID)
		e.mu.Unlock()
	}()

	cooldown := time.Duration(cfg.CooldownMinutes) * time.Minute
	lastWarmed := e.state.lastWarmed(auth.ID)
	if !force && !lastWarmed.IsZero() && now.Sub(lastWarmed) < cooldown {
		baseEv.Outcome = "skipped"
		baseEv.Reason = "cooldown"
		return baseEv, false
	}

	// Ensure we have a fresh quota snapshot before making an auto/smart decision.
	var snap QuotaSnapshot
	needFetch := !hasCached || !cachedSnap.Valid || now.Sub(cachedSnap.FetchedAt) > quotaAutoStaleMaxAge
	if needFetch {
		reqCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.TimeoutSeconds)*time.Second)
		snap = fetchCodexQuota(reqCtx, e.call, auth, e.now())
		cancel()
		e.mu.Lock()
		e.quotas[auth.ID] = snap
		e.mu.Unlock()
	} else {
		snap = cachedSnap
	}

	winState := classifyWindowState(auth, &snap, lastWarmed, cooldown, e.now())

	if !force {
		switch winState {
		case windowStateDisabled:
			baseEv.Outcome = "skipped"
			baseEv.Reason = "account_disabled"
			return baseEv, false
		case windowStateExhaustedWeekly:
			if cfg.SkipIfWeeklyExhausted {
				baseEv.Outcome = "skipped"
				baseEv.Reason = "weekly_exhausted"
				return baseEv, false
			}
		case windowStateExhausted5h:
			baseEv.Outcome = "skipped"
			baseEv.Reason = "five_hour_exhausted"
			return baseEv, false
		case windowStateActive:
			if trigger == "auto" || cfg.SkipIfWindowActive {
				baseEv.Outcome = "skipped"
				baseEv.Reason = "window_active"
				return baseEv, false
			}
		case windowStateUnknown:
			if !snap.HasOAuthToken && snap.Error != "" && strings.Contains(snap.Error, "API key") {
				baseEv.Outcome = "skipped"
				baseEv.Reason = "not_oauth_account"
				return baseEv, false
			}
			// Never auto-warm blindly when quota lookup failed transiently.
			if trigger == "auto" {
				baseEv.Outcome = "skipped"
				baseEv.Reason = "quota_unavailable"
				return baseEv, false
			}
		}
	}

	model := resolveWarmupModel(cfg.Model, authModels, allModels)
	baseEv.Model = model

	started := e.now()
	respHeaders, execErr := e.executeWarmupRequest(cfg, auth.ID, model, callbackID)
	baseEv.DurationMS = e.now().Sub(started).Milliseconds()

	if execErr != nil {
		baseEv.Outcome = "failed"
		baseEv.Error = execErr.Error()
		e.hostLog("warn", "codex warmup request failed", map[string]any{
			"plugin":  e.getPluginID(),
			"auth_id": auth.ID,
			"label":   label,
			"model":   model,
			"trigger": trigger,
			"error":   execErr.Error(),
		})
		return baseEv, true
	}

	e.state.markWarmed(auth.ID, e.now())
	baseEv.Outcome = "warmed"
	baseEv.Reason = "ok"
	e.hostLog("info", "codex 5h quota window warmed", map[string]any{
		"plugin":      e.getPluginID(),
		"auth_id":     auth.ID,
		"label":       label,
		"model":       model,
		"trigger":     trigger,
		"duration_ms": baseEv.DurationMS,
	})

	// Update cached quota from response headers right away if present.
	if hdrSnap, ok := parseQuotaFromResponseHeaders(respHeaders, e.now()); ok {
		e.mu.Lock()
		e.quotas[auth.ID] = hdrSnap
		e.mu.Unlock()
	}

	// Follow up with a fresh /wham/usage probe so reset_at is exact.
	go func(a pluginapi.HostAuthFileEntry) {
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(postWarmRefreshDelay):
		}
		reqCtx, cancel := context.WithTimeout(e.ctx, time.Duration(cfg.TimeoutSeconds)*time.Second)
		fresh := fetchCodexQuota(reqCtx, e.call, a, e.now())
		cancel()
		if fresh.Valid {
			e.mu.Lock()
			e.quotas[a.ID] = fresh
			e.mu.Unlock()
		}
	}(auth)

	return baseEv, true
}

func (e *warmerEngine) executeWarmupRequest(cfg Config, authID, model, callbackID string) (http.Header, error) {
	if e.call == nil {
		return nil, errors.New("host callback unavailable")
	}
	reqBody, err := json.Marshal(map[string]any{
		"model":             model,
		"input":             cfg.Message,
		"max_output_tokens": warmupMinOutputTokens,
	})
	if err != nil {
		return nil, err
	}

	payload := struct {
		pluginapi.HostModelExecutionRequest
		HostCallbackID string `json:"host_callback_id,omitempty"`
	}{
		HostModelExecutionRequest: pluginapi.HostModelExecutionRequest{
			EntryProtocol:  "openai-response",
			ExitProtocol:   "openai-response",
			Model:          model,
			Stream:         false,
			ForcedProvider: "codex",
			AuthID:         authID,
			Body:           reqBody,
		},
		HostCallbackID: callbackID,
	}

	var resp pluginapi.HostModelExecutionResponse
	if err := e.call(pluginabi.MethodHostModelExecute, payload, &resp); err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(resp.Body))
		if len(snippet) > 200 {
			snippet = snippet[:200] + "..."
		}
		if snippet != "" {
			return resp.Headers, fmt.Errorf("upstream HTTP %d: %s", resp.StatusCode, snippet)
		}
		return resp.Headers, fmt.Errorf("upstream HTTP %d", resp.StatusCode)
	}
	return resp.Headers, nil
}

func resolveWarmupModel(configured string, authModels, allModels []string) string {
	if trimmed := strings.TrimSpace(configured); trimmed != "" {
		return trimmed
	}
	if picked := pickPreferredModel(authModels); picked != "" {
		return picked
	}
	if picked := pickPreferredModel(allModels); picked != "" {
		return picked
	}
	return defaultFallbackModel
}

func isNonTextModel(model string) bool {
	lower := strings.ToLower(strings.TrimSpace(model))
	for _, token := range []string{"-image", "image-", "dall-e", "video", "audio", "whisper", "tts", "embedding", "transcribe"} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func filterTextWarmupModels(models []string) []string {
	out := make([]string, 0, len(models))
	for _, m := range models {
		if isNonTextModel(m) {
			continue
		}
		out = append(out, m)
	}
	return out
}

func pickPreferredModel(models []string) string {
	filtered := filterTextWarmupModels(models)
	if len(filtered) == 0 {
		return ""
	}
	avail := make(map[string]string, len(filtered))
	for _, m := range filtered {
		avail[strings.ToLower(m)] = m
	}
	for _, pref := range preferredAutoModels {
		if found, ok := avail[strings.ToLower(pref)]; ok {
			return found
		}
	}
	for _, m := range filtered {
		lower := strings.ToLower(m)
		if strings.Contains(lower, "mini") || strings.Contains(lower, "spark") || strings.Contains(lower, "nano") || strings.Contains(lower, "luna") {
			return m
		}
	}
	for _, m := range filtered {
		lower := strings.ToLower(m)
		if strings.HasPrefix(lower, "gpt-") && !strings.Contains(lower, "review") {
			return m
		}
	}
	return filtered[0]
}
