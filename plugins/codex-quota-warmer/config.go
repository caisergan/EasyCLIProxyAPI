package main

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	"gopkg.in/yaml.v3"
)

const (
	pluginName    = "Codex Quota Warmer"
	pluginID      = "codex-quota-warmer"
	pluginVersion = "1.0.0"
	pluginAuthor  = "EasyCLIProxyAPI Custom"

	defaultTimezone             = "Europe/Istanbul"
	defaultMessage              = "hi"
	defaultCheckIntervalMinutes = 5
	defaultActiveHoursStart     = "07:00"
	defaultActiveHoursEnd       = "23:00"
	defaultCooldownMinutes      = 20
	defaultStaggerSeconds       = 2
	defaultTimeoutSeconds       = 30

	accountModeAll      = "all"
	accountModeSelected = "selected"
)

// Config holds persisted plugin configuration under plugins.configs.codex-quota-warmer.
type Config struct {
	Enabled               bool     `yaml:"enabled" json:"enabled"`
	Priority              int      `yaml:"priority" json:"priority"`
	Model                 string   `yaml:"model" json:"model"`
	Message               string   `yaml:"message" json:"message"`
	Timezone              string   `yaml:"timezone" json:"timezone"`
	AutoWarmEnabled       bool     `yaml:"auto_warm_enabled" json:"auto_warm_enabled"`
	CheckIntervalMinutes  int      `yaml:"check_interval_minutes" json:"check_interval_minutes"`
	ActiveHoursEnabled    bool     `yaml:"active_hours_enabled" json:"active_hours_enabled"`
	ActiveHoursStart      string   `yaml:"active_hours_start" json:"active_hours_start"`
	ActiveHoursEnd        string   `yaml:"active_hours_end" json:"active_hours_end"`
	Schedules             []string `yaml:"schedules" json:"schedules"`
	SkipIfWindowActive    bool     `yaml:"skip_if_window_active" json:"skip_if_window_active"`
	SkipIfWeeklyExhausted bool     `yaml:"skip_if_weekly_exhausted" json:"skip_if_weekly_exhausted"`
	AccountMode           string   `yaml:"account_mode" json:"account_mode"`
	SelectedAccounts      []string `yaml:"selected_accounts" json:"selected_accounts"`
	ExcludedAccounts      []string `yaml:"excluded_accounts" json:"excluded_accounts"`
	CooldownMinutes       int      `yaml:"cooldown_minutes" json:"cooldown_minutes"`
	StaggerSeconds        int      `yaml:"stagger_seconds" json:"stagger_seconds"`
	TimeoutSeconds        int      `yaml:"timeout_seconds" json:"timeout_seconds"`
}

func defaultConfig() Config {
	return Config{
		Enabled:               true,
		Priority:              0,
		Model:                 "",
		Message:               defaultMessage,
		Timezone:              defaultTimezone,
		AutoWarmEnabled:       true,
		CheckIntervalMinutes:  defaultCheckIntervalMinutes,
		ActiveHoursEnabled:    true,
		ActiveHoursStart:      defaultActiveHoursStart,
		ActiveHoursEnd:        defaultActiveHoursEnd,
		Schedules:             []string{"07:00"},
		SkipIfWindowActive:    true,
		SkipIfWeeklyExhausted: true,
		AccountMode:           accountModeAll,
		SelectedAccounts:      []string{},
		ExcludedAccounts:      []string{},
		CooldownMinutes:       defaultCooldownMinutes,
		StaggerSeconds:        defaultStaggerSeconds,
		TimeoutSeconds:        defaultTimeoutSeconds,
	}
}

func parseConfigYAML(raw []byte) (Config, error) {
	cfg := defaultConfig()
	if len(strings.TrimSpace(string(raw))) == 0 {
		return cfg.normalize()
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return cfg, fmt.Errorf("invalid config YAML: %w", err)
	}
	if len(doc.Content) > 0 && doc.Content[0].Kind != yaml.MappingNode {
		return cfg, errors.New("config YAML root must be a mapping")
	}
	// Tolerate unknown host keys (e.g., store metadata) while decoding plugin fields.
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("decode config YAML: %w", err)
	}
	return cfg.normalize()
}

func (c Config) clone() Config {
	out := c
	out.Schedules = append([]string{}, c.Schedules...)
	out.SelectedAccounts = append([]string{}, c.SelectedAccounts...)
	out.ExcludedAccounts = append([]string{}, c.ExcludedAccounts...)
	return out
}

func (c Config) normalize() (Config, error) {
	out := c.clone()
	out.Model = strings.TrimSpace(out.Model)
	out.Message = strings.TrimSpace(out.Message)
	if out.Message == "" {
		out.Message = defaultMessage
	}
	if len(out.Message) > 512 {
		return out, errors.New("message must be at most 512 characters")
	}

	out.Timezone = strings.TrimSpace(out.Timezone)
	if out.Timezone == "" {
		out.Timezone = defaultTimezone
	}
	if _, err := time.LoadLocation(out.Timezone); err != nil {
		return out, fmt.Errorf("invalid timezone %q: %w", out.Timezone, err)
	}

	if out.CheckIntervalMinutes < 1 || out.CheckIntervalMinutes > 120 {
		return out, errors.New("check_interval_minutes must be between 1 and 120")
	}

	start, err := normalizeClockHHMM(out.ActiveHoursStart)
	if err != nil {
		return out, fmt.Errorf("invalid active_hours_start: %w", err)
	}
	end, err := normalizeClockHHMM(out.ActiveHoursEnd)
	if err != nil {
		return out, fmt.Errorf("invalid active_hours_end: %w", err)
	}
	out.ActiveHoursStart = start
	out.ActiveHoursEnd = end

	schedules, err := normalizeSchedules(out.Schedules)
	if err != nil {
		return out, err
	}
	out.Schedules = schedules

	mode := strings.ToLower(strings.TrimSpace(out.AccountMode))
	if mode == "" {
		mode = accountModeAll
	}
	if mode != accountModeAll && mode != accountModeSelected {
		return out, fmt.Errorf("account_mode must be %q or %q", accountModeAll, accountModeSelected)
	}
	out.AccountMode = mode
	out.SelectedAccounts = uniqueSortedTrimmed(out.SelectedAccounts)
	out.ExcludedAccounts = uniqueSortedTrimmed(out.ExcludedAccounts)

	if out.CooldownMinutes < 1 || out.CooldownMinutes > 300 {
		return out, errors.New("cooldown_minutes must be between 1 and 300")
	}
	if out.StaggerSeconds < 0 || out.StaggerSeconds > 30 {
		return out, errors.New("stagger_seconds must be between 0 and 30")
	}
	if out.TimeoutSeconds < 5 || out.TimeoutSeconds > 120 {
		return out, errors.New("timeout_seconds must be between 5 and 120")
	}

	return out, nil
}

func (c Config) location() *time.Location {
	loc, err := time.LoadLocation(c.Timezone)
	if err != nil {
		return time.UTC
	}
	return loc
}

// isAccountTargeted reports whether an auth ID is included by account_mode / selected / excluded lists.
func (c Config) isAccountTargeted(authID string) bool {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	if c.AccountMode == accountModeSelected {
		return stringSliceContains(c.SelectedAccounts, authID)
	}
	return !stringSliceContains(c.ExcludedAccounts, authID)
}

// withinActiveHours reports whether now (in configured timezone) falls inside [ActiveHoursStart, ActiveHoursEnd).
// Supports both daytime windows (07:00-23:00) and overnight windows (22:00-06:00). Equal start/end means 24/7.
func (c Config) withinActiveHours(now time.Time) bool {
	if !c.ActiveHoursEnabled {
		return true
	}
	startMin, err1 := parseClockMinutes(c.ActiveHoursStart)
	endMin, err2 := parseClockMinutes(c.ActiveHoursEnd)
	if err1 != nil || err2 != nil || startMin == endMin {
		return true
	}
	local := now.In(c.location())
	curMin := local.Hour()*60 + local.Minute()
	if startMin < endMin {
		return curMin >= startMin && curMin < endMin
	}
	// Overnight wrap (e.g. 22:00 -> 06:00)
	return curMin >= startMin || curMin < endMin
}

// nextScheduleTime returns the next scheduled timestamp strictly after now, or zero if no schedules exist.
func (c Config) nextScheduleTime(now time.Time) time.Time {
	if len(c.Schedules) == 0 {
		return time.Time{}
	}
	loc := c.location()
	localNow := now.In(loc)
	var earliest time.Time
	for _, entry := range c.Schedules {
		mins, err := parseClockMinutes(entry)
		if err != nil {
			continue
		}
		hour, minute := mins/60, mins%60
		candidate := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), hour, minute, 0, 0, loc)
		if !candidate.After(localNow) {
			candidate = candidate.AddDate(0, 0, 1)
		}
		if earliest.IsZero() || candidate.Before(earliest) {
			earliest = candidate
		}
	}
	return earliest
}

func normalizeClockHHMM(raw string) (string, error) {
	mins, err := parseClockMinutes(raw)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%02d:%02d", mins/60, mins%60), nil
}

func parseClockMinutes(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	parts := strings.Split(trimmed, ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("expected HH:MM, got %q", raw)
	}
	hour, errH := strconv.Atoi(parts[0])
	minute, errM := strconv.Atoi(parts[1])
	if errH != nil || errM != nil || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, fmt.Errorf("invalid HH:MM clock value %q", raw)
	}
	return hour*60 + minute, nil
}

func normalizeSchedules(items []string) ([]string, error) {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		norm, err := normalizeClockHHMM(trimmed)
		if err != nil {
			return nil, fmt.Errorf("invalid schedule entry %q: %w", item, err)
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	sort.Strings(out)
	return out, nil
}

func uniqueSortedTrimmed(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	sort.Strings(out)
	return out
}

func stringSliceContains(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func pluginConfigFields() []pluginapi.ConfigField {
	return []pluginapi.ConfigField{
		{
			Name:        "auto_warm_enabled",
			Type:        pluginapi.ConfigFieldTypeBoolean,
			Default:     true,
			Description: "Otomatik 5h pencere takibi / Auto-warm idle Codex 5h quota windows",
		},
		{
			Name:        "check_interval_minutes",
			Type:        pluginapi.ConfigFieldTypeInteger,
			Default:     defaultCheckIntervalMinutes,
			Description: "Akıllı kontrol aralığı (1–120 dk) / Auto-check interval in minutes (1–120)",
		},
		{
			Name:        "active_hours_enabled",
			Type:        pluginapi.ConfigFieldTypeBoolean,
			Default:     true,
			Description: "Aktif saat penceresi kısıtı / Restrict auto-warm to active hours",
		},
		{
			Name:        "active_hours_start",
			Type:        pluginapi.ConfigFieldTypeString,
			Default:     defaultActiveHoursStart,
			Description: "Aktif saat başlangıcı (HH:MM) / Active hours start (HH:MM)",
		},
		{
			Name:        "active_hours_end",
			Type:        pluginapi.ConfigFieldTypeString,
			Default:     defaultActiveHoursEnd,
			Description: "Aktif saat bitişi (HH:MM) / Active hours end (HH:MM)",
		},
		{
			Name:        "schedules",
			Type:        pluginapi.ConfigFieldTypeArray,
			Default:     []string{"07:00"},
			Description: "Sabit warmup saatleri (HH:MM) / Fixed daily warmup times (HH:MM)",
		},
		{
			Name:        "timezone",
			Type:        pluginapi.ConfigFieldTypeString,
			Default:     defaultTimezone,
			Description: "Saat dilimi (IANA) / IANA timezone (e.g. Europe/Istanbul)",
		},
		{
			Name:        "model",
			Type:        pluginapi.ConfigFieldTypeString,
			Default:     "",
			Description: "Warmup modeli (boş = otomatik en hafif Codex modeli) / Warmup model (empty = auto)",
		},
		{
			Name:        "message",
			Type:        pluginapi.ConfigFieldTypeString,
			Default:     defaultMessage,
			Description: "Minimal warmup mesajı / Minimal warmup prompt message",
		},
		{
			Name:        "skip_if_window_active",
			Type:        pluginapi.ConfigFieldTypeBoolean,
			Default:     true,
			Description: "5h penceresi zaten aktif hesapları atla / Skip accounts with an active 5h window",
		},
		{
			Name:        "skip_if_weekly_exhausted",
			Type:        pluginapi.ConfigFieldTypeBoolean,
			Default:     true,
			Description: "Haftalık kotası dolu hesapları atla / Skip accounts whose 7d quota is exhausted",
		},
		{
			Name:        "account_mode",
			Type:        pluginapi.ConfigFieldTypeEnum,
			Default:     accountModeAll,
			EnumValues:  []string{accountModeAll, accountModeSelected},
			Description: "Hedef hesap modu: all veya selected / Target account mode: all or selected",
		},
		{
			Name:        "selected_accounts",
			Type:        pluginapi.ConfigFieldTypeArray,
			Default:     []string{},
			Description: "Seçili hesap ID listesi (account_mode=selected) / Included auth IDs when account_mode=selected",
		},
		{
			Name:        "excluded_accounts",
			Type:        pluginapi.ConfigFieldTypeArray,
			Default:     []string{},
			Description: "Hariç tutulan hesap ID listesi (account_mode=all) / Excluded auth IDs when account_mode=all",
		},
		{
			Name:        "cooldown_minutes",
			Type:        pluginapi.ConfigFieldTypeInteger,
			Default:     defaultCooldownMinutes,
			Description: "Aynı hesap için tekrar tetikleme koruması (dk) / Per-account dedup cooldown (minutes)",
		},
		{
			Name:        "stagger_seconds",
			Type:        pluginapi.ConfigFieldTypeInteger,
			Default:     defaultStaggerSeconds,
			Description: "Çoklu hesap ısıtmada hesaplar arası bekleme (sn) / Delay between accounts in a batch (seconds)",
		},
		{
			Name:        "timeout_seconds",
			Type:        pluginapi.ConfigFieldTypeInteger,
			Default:     defaultTimeoutSeconds,
			Description: "HTTP ve model istek zaman aşımı (sn) / Timeout per quota/warmup call (seconds)",
		},
	}
}
