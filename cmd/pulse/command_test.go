package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/adonese/pulse/internal/config"
)

func TestServerCommands(t *testing.T) {
	t.Setenv("PULSE_API_TOKEN", "test-operator-key-123456789")
	t.Setenv("PULSE_TD_API_KEY", "test-key")
	t.Setenv("PULSE_FEED", "manual")
	for _, test := range []struct {
		args []string
		mode string
	}{
		{nil, "manual"}, {[]string{"serve"}, "manual"}, {[]string{"live"}, "twelve"},
	} {
		var mode string
		cmd := newCommand(func(_ context.Context, cfg config.Config) error {
			mode = cfg.FeedMode
			return nil
		})
		cmd.SetArgs(append([]string{}, test.args...))
		if err := cmd.ExecuteContext(t.Context()); err != nil || mode != test.mode {
			t.Errorf("args %q: got %q, %v, want %q", test.args, mode, err, test.mode)
		}
	}
}

func TestUtilityCommandsDoNotStartService(t *testing.T) {
	t.Setenv("PULSE_API_TOKEN", "")
	t.Setenv("PULSE_FEED", "invalid")
	execute := func(args ...string) (string, error) {
		cmd := newCommand(func(context.Context, config.Config) error {
			t.Fatal("unexpected server startup")
			return nil
		})
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs(args)
		err := cmd.ExecuteContext(t.Context())
		return out.String(), err
	}
	for _, arg := range []string{"version", "--version"} {
		if got, err := execute(arg); err != nil || got != version+"\n" {
			t.Fatalf("%s: %q, %v", arg, got, err)
		}
	}
	for _, code := range []int{200, 503} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/readyz" {
				t.Errorf("wrong readiness path %q", r.URL.Path)
			}
			w.WriteHeader(code)
		}))
		t.Setenv("PULSE_ADDR", server.Listener.Addr().String())
		_, err := execute("healthcheck")
		server.Close()
		if (err == nil) != (code == 200) {
			t.Errorf("healthcheck HTTP %d: %v", code, err)
		}
	}
	t.Setenv("PULSE_API_TOKEN", "test-operator-key-123456789")
	t.Setenv("PULSE_FEED", "manual")
	for _, args := range [][]string{{"demo"}, {"typo"}, {"version", "extra"}, {"serve", "--unknown"}} {
		if _, err := execute(args...); err == nil {
			t.Errorf("accepted invalid args %v", args)
		}
	}
}
