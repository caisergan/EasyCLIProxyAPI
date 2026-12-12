package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"

	"gopkg.in/yaml.v3"
)

type config struct {
	Enabled             bool     `yaml:"enabled"`
	Priority            int      `yaml:"priority"`
	Providers           []string `yaml:"providers"`
	RefreshSeconds      int      `yaml:"refresh_seconds"`
	FreshnessSeconds    int      `yaml:"freshness_seconds"`
	TimeoutSeconds      int      `yaml:"timeout_seconds"`
	SessionLeaseSeconds int      `yaml:"session_lease_seconds"`
	LeaseWeight         float64  `yaml:"lease_weight"`
	MinRemainingPercent float64  `yaml:"min_remaining_percent"`
	RefreshWorkers      int      `yaml:"refresh_workers"`
	// Store carries host-owned CLIProxyAPI Plugin Store metadata; accepted and ignored.
	Store any `yaml:"store"`
}

func defaultConfig() config {
	return config{
		Enabled:             true,
		Priority:            0,
		Providers:           []string{"codex"},
		RefreshSeconds:      60,
		FreshnessSeconds:    180,
		TimeoutSeconds:      10,
		SessionLeaseSeconds: 3600,
		LeaseWeight:         1.0,
		MinRemainingPercent: 5.0,
		RefreshWorkers:      4,
	}
}

func parseConfig(raw []byte) (config, error) {
	cfg := defaultConfig()
	if len(bytes.TrimSpace(raw)) > 0 {
		var document yaml.Node
		if err := yaml.Unmarshal(raw, &document); err != nil {
			return cfg, err
		}
		if len(document.Content) == 0 {
			// Comments-only YAML yields an empty document; treat as default configuration.
			return cfg, nil
		}
		if len(document.Content) != 1 || document.Content[0].Kind != yaml.MappingNode {
			return cfg, errors.New("config must be a YAML mapping")
		}
		fields := document.Content[0].Content
		seen := make(map[string]struct{}, len(fields)/2)
		for index := 0; index < len(fields); index += 2 {
			keyNode, value := fields[index], fields[index+1]
			if keyNode.Kind != yaml.ScalarNode || keyNode.Tag != "!!str" {
				return cfg, errors.New("configuration keys must be strings")
			}
			name := keyNode.Value
			if _, dup := seen[name]; dup {
				return cfg, fmt.Errorf("duplicate configuration key %q", name)
			}
			seen[name] = struct{}{}

			switch name {
			case "enabled":
				if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" {
					return cfg, errors.New("boolean enabled value required")
				}
			case "providers":
				if value.Kind != yaml.SequenceNode {
					return cfg, errors.New("providers must be an array")
				}
				for _, provider := range value.Content {
					if provider.Kind != yaml.ScalarNode || provider.Tag != "!!str" {
						return cfg, errors.New("provider names must be strings")
					}
				}
			case "priority", "refresh_seconds", "freshness_seconds", "timeout_seconds", "session_lease_seconds", "refresh_workers":
				if value.Kind != yaml.ScalarNode || value.Tag != "!!int" {
					return cfg, fmt.Errorf("integer configuration value required for %s", name)
				}
			case "lease_weight", "min_remaining_percent":
				if value.Kind != yaml.ScalarNode || (value.Tag != "!!int" && value.Tag != "!!float") {
					return cfg, fmt.Errorf("numeric configuration value required for %s", name)
				}
			}
		}

		decoder := yaml.NewDecoder(bytes.NewReader(raw))
		decoder.KnownFields(true)
		if err := decoder.Decode(&cfg); err != nil {
			return cfg, err
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			return cfg, errors.New("config must contain exactly one document")
		}
	}

	if cfg.RefreshSeconds < 1 || cfg.RefreshSeconds > 3600 {
		return cfg, errors.New("refresh_seconds must be between 1 and 3600")
	}
	if cfg.FreshnessSeconds < cfg.RefreshSeconds || cfg.FreshnessSeconds > 7200 {
		return cfg, errors.New("freshness_seconds must be between refresh_seconds and 7200")
	}
	if cfg.TimeoutSeconds < 1 || cfg.TimeoutSeconds > 30 {
		return cfg, errors.New("timeout_seconds must be between 1 and 30")
	}
	if cfg.SessionLeaseSeconds < 0 || cfg.SessionLeaseSeconds > 86400 {
		return cfg, errors.New("session_lease_seconds must be between 0 and 86400")
	}
	if math.IsNaN(cfg.LeaseWeight) || math.IsInf(cfg.LeaseWeight, 0) || cfg.LeaseWeight < 0 || cfg.LeaseWeight > 10 {
		return cfg, errors.New("lease_weight must be a finite number between 0 and 10")
	}
	if math.IsNaN(cfg.MinRemainingPercent) || math.IsInf(cfg.MinRemainingPercent, 0) || cfg.MinRemainingPercent < 0 || cfg.MinRemainingPercent > 99 {
		return cfg, errors.New("min_remaining_percent must be a finite number between 0 and 99")
	}
	if cfg.RefreshWorkers < 1 || cfg.RefreshWorkers > 16 {
		return cfg, errors.New("refresh_workers must be between 1 and 16")
	}
	for _, provider := range cfg.Providers {
		if provider != "codex" {
			return cfg, errors.New("only codex provider is supported")
		}
	}
	return cfg, nil
}
