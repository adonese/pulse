package config

import (
	"testing"
	"time"

	"github.com/adonese/pulse/internal/feed"
)

func TestConfigValidation(t *testing.T) {
	base := map[string]string{"PULSE_API_TOKEN": "unit-test-token-at-least-24-bytes"}
	get := func(k string) string { return base[k] }
	c, err := Parse(get)
	if err != nil || c.Addr != DefaultAddr || c.FeedMode != "manual" || c.Engine.MaxBatchTicks != 256 || c.Twelve.ReadTimeout != feed.DefaultReadTimeout {
		t.Fatalf("defaults: %+v %v", c, err)
	}
	for _, tc := range []struct{ k, v string }{
		{"PULSE_API_TOKEN", "short"},
		{"PULSE_FEED", "unknown"},
		{"PULSE_FEED", "synthetic"},
		{"PULSE_FEED", "twelve"},
		{"PULSE_QUEUE_SIZE", "-1"},
		{"PULSE_MAX_BATCH_TICKS", "x"},
		{"PULSE_TD_READ_TIMEOUT", "0s"},
		{"PULSE_TD_READ_TIMEOUT", "10s"},
		{"PULSE_MAX_ALERTS_PER_BATCH", "0"},
		{"PULSE_WEBHOOK_ALLOW_PRIVATE", "maybe"},
		{"PULSE_WEBHOOK_URL", "https://example.com/hooks"},
	} {
		t.Run(tc.k+tc.v, func(t *testing.T) {
			old := base[tc.k]
			base[tc.k] = tc.v
			defer func() { base[tc.k] = old }()
			if _, err := Parse(get); err == nil {
				t.Fatal("expected invalid configuration")
			}
		})
	}
}

func TestPartialOverrides(t *testing.T) {
	env := map[string]string{
		"PULSE_API_TOKEN":       "unit-test-token-at-least-24-bytes",
		"PULSE_TD_READ_TIMEOUT": "2m",
		"PULSE_QUEUE_SIZE":      "37",
	}
	c, err := Parse(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if c.Twelve.ReadTimeout != 2*time.Minute || c.Engine.QueueSize != 37 || c.FeedMode != "manual" {
		t.Fatal("expected timeout and queue overrides with the default feed")
	}
}

func TestWebhookAndOutboxAgree(t *testing.T) {
	env := map[string]string{"PULSE_API_TOKEN": "unit-test-token-at-least-24-bytes", "PULSE_WEBHOOK_URL": "  "}
	get := func(k string) string { return env[k] }
	c, err := Parse(get)
	if err != nil || c.Engine.EnableOutbox || c.Webhook.URL != "" {
		t.Fatal("blank URL must disable delivery")
	}
	env["PULSE_WEBHOOK_URL"] = " https://example.com/hook "
	env["PULSE_WEBHOOK_SECRET"] = "unit-test-secret-at-least-24-bytes"
	c, err = Parse(get)
	if err != nil || !c.Engine.EnableOutbox || c.Webhook.URL != "https://example.com/hook" {
		t.Fatal("outbox should be enabled")
	}
}
