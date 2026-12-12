package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

//go:embed ui/index.html
var embeddedUIHTML []byte

//go:embed ui/logo.svg
var embeddedLogoSVG []byte

const (
	routePrefix       = "/codex-quota-warmer"
	routeStatus       = routePrefix + "/status"
	routeRefresh      = routePrefix + "/refresh"
	routeWarm         = routePrefix + "/warm"
	routeConfig       = routePrefix + "/config"
	routeHistoryClear = routePrefix + "/history/clear"
	resourceUIPath    = "/ui"
	resourceLogoPath  = "/logo.svg"
)

type rpcManagementRegistration struct {
	Routes    []pluginapi.ManagementRoute `json:"routes,omitempty"`
	Resources []pluginapi.ResourceRoute   `json:"resources,omitempty"`
}

func (e *warmerEngine) registerManagement(req pluginapi.ManagementRegistrationRequest) rpcManagementRegistration {
	if base := strings.TrimSpace(req.ResourceBasePath); base != "" {
		parts := strings.Split(strings.Trim(base, "/"), "/")
		derivedID := ""
		if len(parts) > 0 {
			derivedID = parts[len(parts)-1]
		}
		e.setResourceContext(derivedID, base)
	}
	return rpcManagementRegistration{
		Routes: []pluginapi.ManagementRoute{
			{Method: http.MethodGet, Path: routeStatus},
			{Method: http.MethodPost, Path: routeRefresh},
			{Method: http.MethodPost, Path: routeWarm},
			{Method: http.MethodPost, Path: routeConfig},
			{Method: http.MethodPost, Path: routeHistoryClear},
		},
		Resources: []pluginapi.ResourceRoute{
			{
				Path:        resourceUIPath,
				Menu:        "Codex Quota Warmer",
				Description: "5h Codex quota auto-warmer, scheduler & live monitor",
			},
			{
				Path:        resourceLogoPath,
				Menu:        "",
				Description: "Codex Quota Warmer icon",
			},
		},
	}
}

func (e *warmerEngine) handleManagement(req pluginapi.ManagementRequest, callbackID string) pluginapi.ManagementResponse {
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	path := strings.TrimRight(strings.TrimSpace(req.Path), "/")

	// Browser-navigable resource routes (/v0/resource/plugins/<id>/...)
	if method == http.MethodGet && strings.HasSuffix(path, resourceUIPath) {
		return pluginapi.ManagementResponse{
			StatusCode: http.StatusOK,
			Headers: http.Header{
				"Content-Type":  {"text/html; charset=utf-8"},
				"Cache-Control": {"no-store"},
			},
			Body: embeddedUIHTML,
		}
	}
	if method == http.MethodGet && strings.HasSuffix(path, resourceLogoPath) {
		return pluginapi.ManagementResponse{
			StatusCode: http.StatusOK,
			Headers: http.Header{
				"Content-Type":  {"image/svg+xml"},
				"Cache-Control": {"public, max-age=3600"},
			},
			Body: embeddedLogoSVG,
		}
	}

	// Authenticated Management API routes (/v0/management/codex-quota-warmer/...)
	switch {
	case method == http.MethodGet && strings.HasSuffix(path, routeStatus):
		return e.handleGetStatus(req)
	case method == http.MethodPost && strings.HasSuffix(path, routeRefresh):
		return e.handlePostRefresh(req)
	case method == http.MethodPost && strings.HasSuffix(path, routeWarm):
		return e.handlePostWarm(req, callbackID)
	case method == http.MethodPost && strings.HasSuffix(path, routeConfig):
		return e.handlePostConfig(req)
	case method == http.MethodPost && strings.HasSuffix(path, routeHistoryClear):
		e.state.clearHistory()
		return jsonResponse(http.StatusOK, map[string]any{"ok": true})
	default:
		return jsonResponse(http.StatusNotFound, map[string]any{"error": "route not found"})
	}
}

func (e *warmerEngine) handleGetStatus(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	cfg := e.getConfig()
	ctx, cancel := context.WithTimeout(e.ctx, time.Duration(cfg.TimeoutSeconds+15)*time.Second)
	defer cancel()

	refreshParam := strings.ToLower(strings.TrimSpace(req.Query.Get("refresh")))
	if refreshParam == "1" || refreshParam == "true" {
		_ = e.refreshQuotas(ctx, "")
	}
	status, err := e.buildStatus(ctx, true)
	if err != nil {
		return jsonResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
	return jsonResponse(http.StatusOK, status)
}

func (e *warmerEngine) handlePostRefresh(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	var body struct {
		AuthID string `json:"auth_id"`
	}
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &body)
	}
	cfg := e.getConfig()
	ctx, cancel := context.WithTimeout(e.ctx, time.Duration(cfg.TimeoutSeconds+20)*time.Second)
	defer cancel()

	if err := e.refreshQuotas(ctx, strings.TrimSpace(body.AuthID)); err != nil {
		return jsonResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
	status, err := e.buildStatus(ctx, false)
	if err != nil {
		return jsonResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
	return jsonResponse(http.StatusOK, status)
}

func (e *warmerEngine) handlePostWarm(req pluginapi.ManagementRequest, callbackID string) pluginapi.ManagementResponse {
	var body struct {
		AuthID string `json:"auth_id"`
		Force  bool   `json:"force"`
	}
	if len(req.Body) > 0 {
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return jsonResponse(http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		}
	}

	// Give batch warmups generous time (accounts * timeout, capped at 5 min).
	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Minute)
	defer cancel()

	summary := e.runWarmBatch(ctx, "manual", strings.TrimSpace(body.AuthID), body.Force, callbackID)
	status, _ := e.buildStatus(ctx, false)
	return jsonResponse(http.StatusOK, map[string]any{
		"summary": summary,
		"status":  status,
	})
}

func (e *warmerEngine) handlePostConfig(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	if len(req.Body) == 0 {
		return jsonResponse(http.StatusBadRequest, map[string]any{"error": "empty config body"})
	}
	next := e.getConfig()
	if err := json.Unmarshal(req.Body, &next); err != nil {
		return jsonResponse(http.StatusBadRequest, map[string]any{"error": "invalid config JSON: " + err.Error()})
	}
	normalized, err := next.normalize()
	if err != nil {
		return jsonResponse(http.StatusBadRequest, map[string]any{"error": err.Error()})
	}
	e.updateConfig(normalized)
	return jsonResponse(http.StatusOK, map[string]any{
		"ok":     true,
		"config": normalized,
	})
}

func jsonResponse(statusCode int, value any) pluginapi.ManagementResponse {
	raw, err := json.Marshal(value)
	if err != nil {
		return pluginapi.ManagementResponse{
			StatusCode: http.StatusInternalServerError,
			Headers:    http.Header{"Content-Type": {"application/json; charset=utf-8"}},
			Body:       []byte(`{"error":"marshal failed"}`),
		}
	}
	return pluginapi.ManagementResponse{
		StatusCode: statusCode,
		Headers: http.Header{
			"Content-Type":  {"application/json; charset=utf-8"},
			"Cache-Control": {"no-store"},
		},
		Body: raw,
	}
}
