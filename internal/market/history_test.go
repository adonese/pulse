package market

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/rules"
)

type transport func(*http.Request) (*http.Response, error)

func (fn transport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}
}

func TestDailyCalendarAndSharedRequests(t *testing.T) {
	c := New("test")
	var calls atomic.Int64
	c.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		if req.Header.Get("Authorization") != "apikey test" || strings.Contains(req.URL.RawQuery, "apikey") {
			t.Error("unexpected credential location")
		}
		switch req.URL.Path {
		case "/time_series":
			return response(200, `{"values":[{"datetime":"2999-01-01","close":"120"},{"datetime":"2025-06-09","close":"92"},{"datetime":"2025-06-06","close":"101"},{"datetime":"2025-06-05","close":"99"}]}`), nil
		case "/sma":
			return response(200, `{"values":[{"datetime":"2025-06-09","sma":"102"},{"datetime":"2025-06-05","sma":"100"},{"datetime":"2025-06-06","sma":"100"}]}`), nil
		case "/earnings":
			return response(200, `{"earnings":[{"eps":"12.4"},{"eps":"15"}]}`), nil
		}
		t.Errorf("unexpected request %s", req.URL.Path)
		return response(404, "{}"), nil
	})
	var r rules.Rule
	raw := `{"name":"earnings","symbols":["AAPL"],"condition":{"all":[
        {"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}},
        {"left":{"field":"earnings.earnings.0.eps"},"op":"lt","right":{"field":"earnings.earnings.1.eps"}}
    ]}}`
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		t.Fatal(err)
	}
	if err := r.Compile(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			alerts, err := c.Backtest(t.Context(), r, 2)
			if err != nil || len(alerts) != 1 || alerts[0].TriggeredAt != "2025-06-06" {
				t.Error(alerts, err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 3 {
		t.Fatalf("expected 3 shared requests, got %d", calls.Load())
	}
	if _, ok := field([]byte(`{"earnings":[]}`), "earnings.0.missing"); ok {
		t.Fatal("missing field resolved")
	}
}

func TestProvider429WaitsForMinuteOrCancellation(t *testing.T) {
	c := New("test")
	n := 0
	c.http.Transport = transport(func(*http.Request) (*http.Response, error) {
		n++
		return response(429, `{"code":429}`), nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	if _, err := c.fetch(ctx, "time_series"); err == nil || n > 2 {
		t.Fatalf("retried without waiting: %d, %v", n, err)
	}
}

func TestEvalWarmupNeverMakesRequests(t *testing.T) {
	c := New("test")
	c.http.Transport = transport(func(*http.Request) (*http.Response, error) {
		t.Fatal("requested market history for EVAL tick")
		return nil, nil
	})
	r := rules.Rule{Definition: rules.Definition{Symbols: []string{"EVAL:A"}}, Indicators: map[string]rules.Indicator{"ema": {Name: "ema", Interval: "1min"}}}
	data, err := c.Warmup(t.Context(), r)
	if err != nil || len(data) > 0 {
		t.Fatal(data, err)
	}
}

func TestDailyOutputSelection(t *testing.T) {
	c := New("test")
	c.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Has("output") {
			t.Error("output is a local selector")
		}
		switch req.URL.Path {
		case "/time_series":
			return response(200, `{"values":[{"datetime":"2025-01-01","close":"123"}]}`), nil
		case "/macd":
			return response(200, `{"values":[{"datetime":"2025-01-01","macd":"11","macd_signal":"12","macd_hist":"-1"}]}`), nil
		case "/bbands":
			return response(200, `{"values":[{"datetime":"2025-01-01","upper_band":"13","middle_band":"12","lower_band":"11"}]}`), nil
		}
		t.Errorf("unexpected request %s", req.URL.Path)
		return response(404, "{}"), nil
	})
	for _, tc := range []struct {
		name, output, line string
		want               float64
	}{
		{"macd", "", "macd", 11}, {"macd", "macd_signal", "macd_signal", 12}, {"macd", "macd_hist", "macd_hist", -1},
		{"bbands", "", "upper_band", 13}, {"bbands", "middle_band", "middle_band", 12}, {"bbands", "lower_band", "lower_band", 11},
	} {
		var r rules.Rule
		r.Name, r.Symbols = "line", []string{"BTC/USD"}
		params := map[string]any{"name": tc.name, "interval": "1day"}
		if tc.output != "" {
			params["output"] = tc.output
		}
		r.Condition = rules.Condition{Left: &rules.Operand{Indicator: params}, Op: "lt", Right: &rules.Operand{Price: &struct{}{}}}
		if err := r.Compile(); err != nil {
			t.Fatal(err)
		}
		a, err := c.Backtest(t.Context(), r, 1)
		if err != nil || len(a) != 1 || a[0].Values[tc.name+".1day."+tc.line] != tc.want {
			t.Fatalf("%+v: %+v %v", tc, a, err)
		}
	}
}
