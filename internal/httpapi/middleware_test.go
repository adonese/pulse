package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/rules"
)

func TestEscapedTraderIDsAreDistinct(t *testing.T) {
	_, server := setup(t)
	body := []byte(`{"name":"test","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	status, raw := call(t, server, "POST", "/users/a+b%2Fc/rules", "", body)
	var created rules.Rule
	if status != 201 || json.Unmarshal(raw, &created) != nil || created.ID == "" {
		t.Fatal(status, string(raw))
	}
	for _, id := range []string{"a%20b%2Fc", "a+b%252Fc"} {
		status, raw := call(t, server, "GET", "/users/"+id+"/rules", "", nil)
		if status != 200 || strings.TrimSpace(string(raw)) != `{"rules":[]}` {
			t.Error(id, status, string(raw))
		}
	}
	status, raw = call(t, server, "DELETE", "/users/a%2Bb%2Fc/rules/"+created.ID, "", nil)
	if status != 204 {
		t.Fatal(status, string(raw))
	}
}

func TestRoutingAndRecovery(t *testing.T) {
	handler := New(nil, Config{Token: testToken, Status: func() any { panic("private details") }}, nil)
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{"GET", "/traders.html", 200}, {"GET", "/openapi.json", 200}, {"HEAD", "/livez", 200},
		{"GET", "/users/bad%00user/rules", 400}, {"POST", "/eval/ticks", 400},
		{"GET", "/missing", 404}, {"POST", "/v1/status", 405}, {"GET", "/v1/status", 500},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+testToken)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.want || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s %s: got %d, headers %v", tc.method, tc.path, w.Code, w.Header())
		}
		if tc.want >= 400 && (!json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), "private details")) {
			t.Errorf("%s: unexpected error %s", tc.path, w.Body)
		}
	}
}

func TestSlowBacktestsLeaveRoomForTicksAndReads(t *testing.T) {
	e, _ := setup(t)
	started, release := make(chan struct{}, 32), make(chan struct{})
	var def rules.Definition
	if err := json.Unmarshal([]byte(`{"name":"test","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`), &def); err != nil {
		t.Fatal(err)
	}
	id, err := e.CreateRule(t.Context(), "test", def, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := New(e, Config{Backtest: func(ctx context.Context, _ rules.Rule, _ int) ([]rules.Alert, error) {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) < time.Minute {
			t.Error("backtest missing extended deadline")
		}
		started <- struct{}{}
		select {
		case <-release:
			return []rules.Alert{}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}, nil)
	request := func(method, path, body string) int {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Code
	}
	done := make(chan int, 33)
	for range cap(done) {
		go func() {
			done <- request("GET", "/users/test/rules/"+id+"/backtest", "")
		}()
	}
	t.Cleanup(func() {
		close(release)
		for range cap(done) {
			if code := <-done; code != 200 {
				t.Errorf("queued backtest got HTTP %d", code)
			}
		}
	})
	for range cap(started) {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("backtests did not start")
		}
	}
	if code := request("GET", "/users/test/alerts", ""); code != 200 {
		t.Errorf("alert read blocked: %d", code)
	}
	if code := request("POST", "/eval/ticks", `{"ticks":[{"symbol":"EVAL:A","price":100,"timestamp":"2026-12-12T08:00:00Z"}]}`); code != 200 {
		t.Errorf("evaluation blocked: %d", code)
	}
}
