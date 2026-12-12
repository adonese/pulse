// Package config parses the process environment once, before any network or disk work.
package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/delivery"
	"github.com/adonese/pulse/internal/engine"
	"github.com/adonese/pulse/internal/feed"
)

const DefaultAddr = "127.0.0.1:8080"

type Config struct {
	Addr     string
	DataPath string
	APIToken string
	FeedMode string
	Engine   engine.Options
	Twelve   feed.Config
	Webhook  delivery.Config
}

// Load applies the selected command's feed mode before validating credentials.
// An empty mode uses PULSE_FEED.
func Load(mode string) (Config, error) {
	return Parse(func(key string) string {
		if key == "PULSE_FEED" && mode != "" {
			return mode
		}
		return os.Getenv(key)
	})
}

func Parse(get func(string) string) (Config, error) {
	value := func(k, d string) string {
		if v := get(k); v != "" {
			return v
		}
		return d
	}
	c := Config{
		Addr:     value("PULSE_ADDR", DefaultAddr),
		DataPath: value("PULSE_DATA", "./data/pulse.db"),
		APIToken: get("PULSE_API_TOKEN"),
		FeedMode: value("PULSE_FEED", "manual"),
		Engine:   engine.Options{}.WithDefaults(),
		Twelve: feed.Config{
			URL:         value("PULSE_TD_URL", feed.DefaultURL),
			APIKey:      get("PULSE_TD_API_KEY"),
			Symbols:     split(value("PULSE_TD_SYMBOLS", "BTC/USD")),
			ReadTimeout: feed.DefaultReadTimeout,
		},
		Webhook: delivery.Config{
			URL:          strings.TrimSpace(get("PULSE_WEBHOOK_URL")),
			Secret:       get("PULSE_WEBHOOK_SECRET"),
			AllowedHosts: split(get("PULSE_WEBHOOK_ALLOWED_HOSTS")),
		},
	}
	if len(c.APIToken) < 24 || c.APIToken == "REPLACE_WITH_RANDOM_TOKEN" || strings.TrimSpace(c.APIToken) != c.APIToken {
		return c, fmt.Errorf("PULSE_API_TOKEN must contain at least 24 bytes (generate with openssl rand -hex 24)")
	}
	if _, _, err := net.SplitHostPort(c.Addr); err != nil {
		return c, fmt.Errorf("PULSE_ADDR must be host:port: %w", err)
	}
	if c.FeedMode != "manual" && c.FeedMode != "twelve" {
		return c, fmt.Errorf("PULSE_FEED must be manual or twelve")
	}
	if c.FeedMode == "twelve" && c.Twelve.APIKey == "" {
		return c, fmt.Errorf("PULSE_TD_API_KEY is required for twelve mode")
	}
	if c.Webhook.URL != "" && len(c.Webhook.Secret) < delivery.MinSecretBytes {
		return c, fmt.Errorf("PULSE_WEBHOOK_SECRET must contain at least %d bytes when a webhook is configured", delivery.MinSecretBytes)
	}
	for _, field := range []struct {
		key      string
		dst      *int
		min, max int
	}{
		{"PULSE_QUEUE_SIZE", &c.Engine.QueueSize, 1, 4096},
		{"PULSE_MAX_BATCH_TICKS", &c.Engine.MaxBatchTicks, 1, 4096},
		{"PULSE_MAX_ALERTS_PER_BATCH", &c.Engine.MaxAlertsPerBatch, 1, 1_000_000},
		{"PULSE_MAX_RULES", &c.Engine.MaxRules, 1, 1_000_000},
		{"PULSE_MAX_INSTRUMENTS", &c.Engine.MaxInstruments, 1, 100_000},
		{"PULSE_MAX_HISTORY_POINTS", &c.Engine.MaxHistoryPoints, 2, 10_000_000},
		{"PULSE_MAX_RULE_STATES", &c.Engine.MaxRuleStates, 1, 10_000_000},
	} {
		raw := get(field.key)
		if raw == "" {
			continue
		}
		v, err := strconv.Atoi(raw)
		if err != nil || v < field.min || v > field.max {
			return c, fmt.Errorf("%s must be an integer in [%d, %d]", field.key, field.min, field.max)
		}
		*field.dst = v
	}
	c.Engine.EnableOutbox = c.Webhook.URL != ""
	c.Twelve.BatchSize = c.Engine.MaxBatchTicks
	if raw := get("PULSE_TD_READ_TIMEOUT"); raw != "" {
		timeout, err := time.ParseDuration(raw)
		if err != nil || timeout <= feed.DefaultHeartbeat || timeout > 10*time.Minute {
			return c, fmt.Errorf("PULSE_TD_READ_TIMEOUT must be greater than %s and at most 10m", feed.DefaultHeartbeat)
		}
		c.Twelve.ReadTimeout = timeout
	}
	var err error
	c.Webhook.AllowPrivate, err = strconv.ParseBool(value("PULSE_WEBHOOK_ALLOW_PRIVATE", "false"))
	if err != nil {
		return c, fmt.Errorf("PULSE_WEBHOOK_ALLOW_PRIVATE must be true or false")
	}
	return c, nil
}

func split(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
