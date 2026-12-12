package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const (
	quotaURL             = "https://chatgpt.com/backend-api/wham/usage"
	quotaUserAgent       = "codex-quota-spread/0.1.0"
	maxQuotaResponseSize = 1 << 20
)

type quota struct {
	EffectiveRemaining float64
	SecondaryRemaining float64
	EarliestReset      time.Time
	Observed           time.Time
	Valid              bool
	Exhausted          bool
}

func fetchQuota(ctx context.Context, call hostCall, id string, now time.Time) quota {
	if call == nil || ctx.Err() != nil {
		return quota{}
	}
	var list struct {
		Files []pluginapi.HostAuthFileEntry `json:"files"`
	}
	if call(pluginabi.MethodHostAuthList, struct{}{}, &list) != nil {
		return quota{}
	}
	for _, auth := range list.Files {
		if auth.ID != id || !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") ||
			auth.Disabled || auth.Unavailable || auth.RuntimeOnly || auth.AuthIndex == "" {
			continue
		}
		var credential pluginapi.HostAuthGetResponse
		if call(pluginabi.MethodHostAuthGet, pluginapi.HostAuthGetRequest{AuthIndex: auth.AuthIndex}, &credential) != nil {
			return quota{}
		}
		var secret struct {
			AccessToken string `json:"access_token"`
			AccountID   string `json:"account_id"`
		}
		if json.Unmarshal(credential.JSON, &secret) != nil || secret.AccessToken == "" {
			return quota{}
		}
		headers := http.Header{
			"Authorization": {"Bearer " + secret.AccessToken},
			"Accept":        {"application/json"},
			"User-Agent":    {quotaUserAgent},
		}
		if secret.AccountID != "" {
			headers.Set("Chatgpt-Account-Id", secret.AccountID)
		}
		body, err := quotaHTTP(ctx, call, headers)
		if err != nil {
			return quota{}
		}
		return parseQuota(body, now)
	}
	return quota{}
}

func quotaHTTP(ctx context.Context, call hostCall, headers http.Header) ([]byte, error) {
	var operation struct {
		ID string `json:"operation_id"`
	}
	if err := call(pluginabi.MethodHostHTTPOperationOpen, struct{}{}, &operation); err != nil {
		return nil, err
	}
	if operation.ID == "" {
		return nil, errors.New("missing HTTP operation")
	}
	finished := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		select {
		case <-ctx.Done():
			_ = call(pluginabi.MethodHostHTTPCancel, map[string]string{"operation_id": operation.ID}, nil)
		case <-finished:
		}
	}()
	defer func() {
		close(finished)
		<-joined
	}()
	var response pluginapi.HTTPResponse
	err := call(pluginabi.MethodHostHTTPDo, map[string]any{
		"operation_id": operation.ID,
		"method":       "GET",
		"url":          quotaURL,
		"headers":      headers,
	}, &response)
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil || response.StatusCode != http.StatusOK || len(response.Body) > maxQuotaResponseSize {
		return nil, errors.New("quota unavailable")
	}
	return response.Body, nil
}

func rawField(fields map[string]json.RawMessage, keys ...string) (json.RawMessage, bool) {
	for _, key := range keys {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			continue
		}
		return trimmed, true
	}
	return nil, false
}

func parseBoolField(raw json.RawMessage) (bool, bool) {
	var value bool
	if json.Unmarshal(raw, &value) != nil {
		return false, false
	}
	return value, true
}

func parseFloatField(raw json.RawMessage) (float64, bool) {
	var value float64
	if json.Unmarshal(raw, &value) == nil {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, false
		}
		return value, true
	}
	var text string
	if json.Unmarshal(raw, &text) != nil {
		return 0, false
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, false
	}
	return parsed, true
}

func parseResetTime(value json.RawMessage) (time.Time, bool) {
	var text string
	if json.Unmarshal(value, &text) == nil {
		trimmed := strings.TrimSpace(text)
		if trimmed == "" {
			return time.Time{}, false
		}
		if stamp, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			return stamp, true
		}
		text = trimmed
	} else {
		text = strings.TrimSpace(string(value))
	}
	number, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) || number <= 0 {
		return time.Time{}, false
	}
	if number >= 1e12 {
		number /= 1000
	}
	if number < 1e9 || number > 1e11 {
		return time.Time{}, false
	}
	seconds, fraction := math.Modf(number)
	return time.Unix(int64(seconds), int64(fraction*1e9)), true
}

func parseQuota(raw []byte, now time.Time) quota {
	var root map[string]json.RawMessage
	if json.Unmarshal(raw, &root) != nil {
		return quota{}
	}
	// Only inspect general rate_limit; explicitly ignore code_review_rate_limit and additional_rate_limits.
	rateLimitRaw, ok := rawField(root, "rate_limit", "rateLimit")
	if !ok {
		return quota{}
	}
	var rateLimit map[string]json.RawMessage
	if json.Unmarshal(rateLimitRaw, &rateLimit) != nil || rateLimit == nil {
		return quota{}
	}

	exhausted := false
	if allowedRaw, exists := rawField(rateLimit, "allowed"); exists {
		allowed, valid := parseBoolField(allowedRaw)
		if !valid {
			return quota{}
		}
		if !allowed {
			exhausted = true
		}
	}
	if reachedRaw, exists := rawField(rateLimit, "limit_reached", "limitReached"); exists {
		reached, valid := parseBoolField(reachedRaw)
		if !valid {
			return quota{}
		}
		if reached {
			exhausted = true
		}
	}

	var remainings []float64
	var earliestReset time.Time

	for _, keyPair := range [][2]string{
		{"primary_window", "primaryWindow"},
		{"secondary_window", "secondaryWindow"},
	} {
		windowRaw, exists := rawField(rateLimit, keyPair[0], keyPair[1])
		if !exists {
			continue
		}
		var window map[string]json.RawMessage
		if json.Unmarshal(windowRaw, &window) != nil || window == nil {
			return quota{}
		}

		if resetAtRaw, hasResetAt := rawField(window, "reset_at", "resetAt"); hasResetAt {
			stamp, valid := parseResetTime(resetAtRaw)
			if !valid || !stamp.After(now) {
				// Reject malformed or already-expired window reset timestamps so stale
				// pre-reset quota snapshots are never trusted.
				return quota{}
			}
			if earliestReset.IsZero() || stamp.Before(earliestReset) {
				earliestReset = stamp
			}
		} else if resetAfterRaw, hasResetAfter := rawField(window, "reset_after_seconds", "resetAfterSeconds"); hasResetAfter {
			seconds, valid := parseFloatField(resetAfterRaw)
			if !valid || seconds < 0 {
				return quota{}
			}
			if seconds > 0 {
				stamp := now.Add(time.Duration(seconds * float64(time.Second)))
				if earliestReset.IsZero() || stamp.Before(earliestReset) {
					earliestReset = stamp
				}
			}
		}

		if usedRaw, hasUsed := rawField(window, "used_percent", "usedPercent"); hasUsed {
			used, valid := parseFloatField(usedRaw)
			if !valid || used < 0 {
				return quota{}
			}
			if used >= 100 {
				exhausted = true
				remainings = append(remainings, 0)
			} else {
				remainings = append(remainings, 100-used)
			}
		}
	}

	if exhausted {
		return quota{
			EffectiveRemaining: 0,
			SecondaryRemaining: 0,
			EarliestReset:      earliestReset,
			Observed:           now,
			Valid:              true,
			Exhausted:          true,
		}
	}

	if len(remainings) == 0 {
		return quota{}
	}

	effective := remainings[0]
	secondary := remainings[0]
	for _, r := range remainings[1:] {
		if r < effective {
			effective = r
		}
		if r > secondary {
			secondary = r
		}
	}

	return quota{
		EffectiveRemaining: effective,
		SecondaryRemaining: secondary,
		EarliestReset:      earliestReset,
		Observed:           now,
		Valid:              true,
		Exhausted:          false,
	}
}
