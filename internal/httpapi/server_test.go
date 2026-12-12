package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
)

const testToken = "testing-operator-token-32-characters"

func setup(t *testing.T) (*engine.Engine, *httptest.Server) {
	t.Helper()
	e, err := engine.Open(filepath.Join(t.TempDir(), "pulse.db"), engine.Options{EnableOutbox: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := Config{
		Token: testToken, Shutdown: ctx,
		Status: func() any { return map[string]any{"engine": e.Stats(), "mode": "manual"} },
	}
	s := httptest.NewServer(New(e, cfg, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(s.Close)
	return e, s
}

func call(t *testing.T, s *httptest.Server, method, path, token string, body []byte) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, s.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b
}

func tick(id, price string, second int) domain.Tick {
	p, _ := domain.ParseDecimal(price)
	return domain.Tick{ID: id, Source: "http-test", Instrument: "BTC/USD", Price: p, Time: time.Date(2026, 12, 12, 8, 12, second, 0, time.UTC)}
}

func submitBody(t *testing.T, ticks ...domain.Tick) []byte {
	t.Helper()
	b, err := json.Marshal(map[string]any{"ticks": ticks})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAPIAuthAndInputBounds(t *testing.T) {
	_, s := setup(t)
	if status, _ := call(t, s, "POST", "/v1/ticks", "", []byte(`{"ticks":[]}`)); status != 401 {
		t.Fatalf("operator tick ingestion without a token returned %d", status)
	}
	for _, path := range []string{"/v1/status", "/v1/rules", "/v1/quotes", "/v1/alerts", "/v1/events", "/v1/deliveries", "/metrics"} {
		status, _ := call(t, s, "GET", path, "", nil)
		if status != 401 {
			t.Fatalf("%s unauthorized=%d", path, status)
		}
		status, _ = call(t, s, "GET", path, "wrong", nil)
		if status != 401 {
			t.Fatalf("%s wrong token=%d", path, status)
		}
	}
	for _, path := range []string{"/livez", "/readyz", "/", "/app.js", "/style.css"} {
		status, _ := call(t, s, "GET", path, "", nil)
		if status != 200 {
			t.Fatalf("%s public=%d", path, status)
		}
	}
	for _, body := range []string{`{"ticks":[],"unknown":true}`, `{"ticks":[]} {}`, `{"ticks":[{"id":"a","source":"x","instrument":"BTC/USD","price":0,"time":"2026-12-12T08:12:00Z"}]}`} {
		status, _ := call(t, s, "POST", "/v1/ticks", testToken, []byte(body))
		if status != 400 {
			t.Fatalf("bad body status %d: %s", status, body)
		}
	}
	status, data := call(t, s, "POST", "/v1/ticks", testToken, []byte(`{"ticks":[]}`))
	if status != 400 || !bytes.Contains(data, []byte(`"invalid_batch"`)) {
		t.Fatalf("empty batch: %d %s", status, data)
	}
	status, _ = call(t, s, "POST", "/v1/ticks", testToken, []byte(`{"ticks":[`+strings.Repeat(" ", 1<<20)+`]}`))
	if status != 413 {
		t.Fatalf("body cap: %d", status)
	}
	for _, path := range []string{"/v1/alerts?after=-1", "/v1/alerts?limit=501", "/v1/events?after=999"} {
		status, _ := call(t, s, "GET", path, testToken, nil)
		if status != 400 {
			t.Fatalf("cursor %s: %d", path, status)
		}
	}
}

func TestFullLastRulePage(t *testing.T) {
	e, server := setup(t)
	for _, id := range []string{"a", "b"} {
		_, err := e.PutRule(t.Context(), domain.Rule{
			ID: id, Name: id, Kind: domain.Above, Instrument: "BTC/USD", Threshold: domain.Decimal(domain.Scale),
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	after := ""
	for _, id := range []string{"a", "b"} {
		status, body := call(t, server, "GET", "/v1/rules?limit=1&after_id="+after, testToken, nil)
		var page struct {
			Rules []domain.RuleView `json:"rules"`
			Next  string            `json:"next_after_id"`
			More  bool              `json:"has_more"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		if status != 200 || len(page.Rules) != 1 || page.Rules[0].ID != id || page.Next != id || page.More != (id == "a") {
			t.Fatalf("page after %q: %d %s", after, status, body)
		}
		after = page.Next
	}
}

func TestAPIIdempotencyAtomicityAndJournal(t *testing.T) {
	e, s := setup(t)
	rule := []byte(`{"name":"Cross 100","instrument":"BTC/USD","kind":"cross_up","threshold":"100","mode":"edge"}`)
	for i := 0; i < 2; i++ {
		status, b := call(t, s, "PUT", "/v1/rules/cross", testToken, rule)
		if status != 200 {
			t.Fatalf("rule %d: %d %s", i, status, b)
		}
	}
	status, _ := call(t, s, "PUT", "/v1/rules/cross", testToken, bytes.ReplaceAll(rule, []byte(`"100"`), []byte(`"101"`)))
	if status != 409 {
		t.Fatalf("immutable rule: %d", status)
	}
	// Separate updates within one provider second must remain distinguishable.
	body := submitBody(t, tick("t0", "99", 0), tick("t1", "100", 0), tick("t2", "101", 0), tick("t3", "102", 0), tick("t4", "100", 1), tick("t5", "101", 2))
	status, b := call(t, s, "POST", "/v1/ticks", testToken, body)
	if status != 200 {
		t.Fatalf("ingest: %d %s", status, b)
	}
	var got domain.BatchResult
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Accepted != 6 || got.Alerts != 2 {
		t.Fatalf("result %+v", got)
	}
	status, b = call(t, s, "POST", "/v1/ticks", testToken, body)
	if status != 200 {
		t.Fatalf("replay: %s", b)
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Duplicates != 6 || got.Alerts != 0 {
		t.Fatalf("replayed %+v", got)
	}
	before := e.Stats()
	status, _ = call(t, s, "POST", "/v1/ticks", testToken, submitBody(t, tick("new-uncommitted", "99", 3), tick("t2", "500", 0)))
	if status != 409 {
		t.Fatalf("conflict: %d", status)
	}
	after := e.Stats()
	if after.AcceptedTicks != before.AcceptedTicks || after.LastCursor != before.LastCursor {
		t.Fatal("batch partially committed")
	}
	status, b = call(t, s, "GET", "/v1/alerts?after=1", testToken, nil)
	if status != 200 {
		t.Fatalf("alerts: %s", b)
	}
	var page struct {
		Alerts []domain.Alert `json:"alerts"`
		Next   uint64         `json:"next_cursor"`
	}
	if err := json.Unmarshal(b, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Alerts) != 1 || page.Alerts[0].Cursor != 2 || page.Next != 2 {
		t.Fatalf("page %s", b)
	}
	status, b = call(t, s, "GET", "/v1/deliveries", testToken, nil)
	if status != 200 || !bytes.Contains(b, []byte(`"attempts":0`)) {
		t.Fatalf("outbox: %d %s", status, b)
	}
	status, b = call(t, s, "GET", "/metrics", testToken, nil)
	if status != 200 || !bytes.Contains(b, []byte("pulse_accepted_ticks_total 6")) {
		t.Fatalf("metrics: %s", b)
	}
	status, _ = call(t, s, "DELETE", "/v1/rules/cross", testToken, nil)
	if status != 204 {
		t.Fatalf("delete %d", status)
	}
	status, _ = call(t, s, "PUT", "/v1/rules/cross", testToken, rule)
	if status != 409 {
		t.Fatalf("tombstone identity %d", status)
	}
}

func TestSSECatchupResumeAndLive(t *testing.T) {
	e, s := setup(t)
	_, err := e.PutRule(context.Background(), domain.Rule{ID: "above", Name: "Above 100", Instrument: "BTC/USD", Kind: domain.Above, Threshold: domain.Decimal(100 * domain.Scale), Mode: domain.Edge})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.Submit(context.Background(), []domain.Tick{tick("a", "101", 0), tick("b", "99", 1), tick("c", "101", 2)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", s.URL+"/v1/events?after=0", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Last-Event-ID", "1")
	resp, err := s.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		t.Fatalf("SSE status %d", resp.StatusCode)
	}
	scan := bufio.NewScanner(resp.Body)
	readAlert := func() domain.Alert {
		t.Helper()
		for scan.Scan() {
			if strings.HasPrefix(scan.Text(), "data: ") {
				var a domain.Alert
				if err := json.Unmarshal([]byte(strings.TrimPrefix(scan.Text(), "data: ")), &a); err != nil {
					t.Fatal(err)
				}
				return a
			}
		}
		t.Fatalf("SSE stopped: %v", scan.Err())
		return domain.Alert{}
	}
	if a := readAlert(); a.Cursor != 2 {
		t.Fatalf("resume gave %+v", a)
	}
	_, err = e.Submit(ctx, []domain.Tick{tick("d", "99", 3), tick("e", "102", 4)})
	if err != nil {
		t.Fatal(err)
	}
	if a := readAlert(); a.Cursor != 3 {
		t.Fatalf("live gave %+v", a)
	}
}

func TestAPIClosedEngineAndReady(t *testing.T) {
	e, s := setup(t)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	status, _ := call(t, s, "GET", "/readyz", "", nil)
	if status != 503 {
		t.Fatalf("ready after close: %d", status)
	}
	status, _ = call(t, s, "POST", "/v1/ticks", testToken, submitBody(t, tick("a", "101", 0)))
	if status != 503 {
		t.Fatalf("closed status: %d", status)
	}
}
