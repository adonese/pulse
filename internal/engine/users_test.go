package engine

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/rules"
)

func addDefinition(t *testing.T, e *Engine, user, raw string) string {
	t.Helper()
	var def rules.Definition
	if err := json.Unmarshal([]byte(raw), &def); err != nil {
		t.Fatal(err)
	}
	id, err := e.CreateRule(t.Context(), user, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestEvalClosedCandlesSurviveRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "db")
	open := func() *Engine {
		e, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})
		return e
	}
	e := open()
	addDefinition(t, e, "a", `{"name":"cross SMA","symbols":["EVAL:X"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":2}}}}`)
	tick := func(seconds int64, price int64) domain.Tick {
		return domain.Tick{Instrument: "EVAL:X", Time: time.Unix(seconds, 0), Price: domain.Decimal(price * domain.Scale)}
	}
	submitEval := func(ticks ...domain.Tick) {
		t.Helper()
		if _, err := e.SubmitEval(ctx, ticks); err != nil {
			t.Fatal(err)
		}
	}
	submitEval(tick(0, 120), tick(59, 100), tick(60, 104), tick(120, 101))
	if a, err := e.UserAlerts(ctx, "a", time.Time{}); err != nil || len(a) != 0 {
		t.Fatal(a, err)
	}
	if _, err := e.SubmitEval(ctx, []domain.Tick{tick(181, 300), tick(119, 50)}); err == nil {
		t.Fatal("accepted reversed order")
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = open()
	submitEval(tick(121, 103), tick(122, 104))
	a, err := e.UserAlerts(ctx, "a", time.Time{})
	if err != nil || len(a) != 1 || a[0].TriggeredAt != "1970-01-01T00:02:01Z" {
		t.Fatal(a, err)
	}
	if names, err := e.Symbols(ctx); err != nil || len(names) != 0 {
		t.Fatal("subscribed to EVAL symbol")
	}
}

func TestExchangeAliasAndSharedSubscriptions(t *testing.T) {
	e := openTest(t, Options{})
	ctx := t.Context()
	const raw = `{"name":"btc","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`
	a := addDefinition(t, e, "a", raw)
	b := addDefinition(t, e, "b", raw)
	tick := testTick("1", "1", 0)
	tick.Source = "twelvedata"
	tick.Instrument = "BTC/USD@BINANCE"
	submit(t, e, tick)
	if err := e.DeleteUserRule(ctx, "a", a); err != nil {
		t.Fatal(err)
	}
	if names, err := e.Symbols(ctx); err != nil || len(names) != 1 || names[0] != "BTC/USD" {
		t.Fatal(names, err)
	}
	for _, user := range []string{"a", "b"} {
		alerts, err := e.UserAlerts(ctx, user, time.Time{})
		if err != nil || len(alerts) != 1 || alerts[0].Symbol != "BTC/USD" {
			t.Fatal(alerts, err)
		}
	}
	if err := e.DeleteUserRule(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if names, err := e.Symbols(ctx); err != nil || len(names) != 0 {
		t.Fatal(names, err)
	}
}

func TestNewsFiresOncePerFreshRelease(t *testing.T) {
	now := baseTime
	e := openTest(t, Options{Clock: func() time.Time { return now }})
	ctx := context.Background()
	id := addDefinition(t, e, "a", `{"name":"AAPL releases","symbols":["AAPL"],"condition":{"news":{}}}`)
	subs, err := e.NewsRules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour)
	for range 2 {
		if err := e.PublishNews(ctx, "AAPL", subs["AAPL"], []Release{
			{ID: "before", Time: baseTime.Add(-time.Second)},
			{ID: "one", Time: now}, {ID: "two", Time: now},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.DeleteUserRule(ctx, "a", id); err != nil {
		t.Fatal(err)
	}
	if err := e.PublishNews(ctx, "AAPL", subs["AAPL"], []Release{{ID: "three", Time: now}}); err != nil {
		t.Fatal(err)
	}
	if a, err := e.UserAlerts(ctx, "a", time.Time{}); err != nil || len(a) != 2 {
		t.Fatal(a, err)
	}
}

func liveTick(id, price string, minute int) domain.Tick {
	tick := testTick(id, price, minute*60)
	tick.Source = "twelvedata"
	tick.Instrument = "BTC/USD@TEST"
	return tick
}

func TestLiveTriggerUsesReceiptAndCandleUsesProviderMinute(t *testing.T) {
	now := baseTime.Add(65 * time.Second)
	e := openTest(t, Options{Clock: func() time.Time { return now }})
	addDefinition(t, e, "price", `{"name":"price","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`)
	addDefinition(t, e, "sma", `{"name":"close","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":100}}}`)
	a, b, c := liveTick("a", "99", 0), liveTick("b", "101", 0), liveTick("c", "102", 1)
	a.ReceivedAt = baseTime.Add(59 * time.Second)
	b.ReceivedAt = now.Add(-25 * time.Millisecond)
	c.ReceivedAt = now.Add(-10 * time.Millisecond)
	submit(t, e, a, b, c)
	for user, received := range map[string]time.Time{"price": b.ReceivedAt, "sma": c.ReceivedAt} {
		alerts, err := e.UserAlerts(t.Context(), user, time.Time{})
		if err != nil || len(alerts) != 1 || alerts[0].TriggeredAt != received.Format(time.RFC3339Nano) || !alerts[0].DetectedAt.Equal(now) {
			t.Fatalf("%s: %+v, %v", user, alerts, err)
		}
	}
	b.ReceivedAt = now
	if submit(t, e, b).Duplicates != 1 {
		t.Fatal("local receipt time changed the retry identity")
	}
}

func TestLiveCorrectionPreservesQuoteAndSurvivesRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pulse.db")
	open := func() *Engine {
		e, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})
		return e
	}
	e := open()
	addDefinition(t, e, "sma", `{"name":"corrected","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":100}}}`)
	addDefinition(t, e, "price", `{"name":"price","symbols":["BTC/USD:TEST"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":110}}}`)
	submit(t, e, liveTick("a", "90", 0), liveTick("b", "100", 1))
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = open()
	correction := liveTick("c", "120", 0)
	r := submit(t, e, correction)
	if r.Accepted != 1 || r.Stale != 0 {
		t.Fatal(r)
	}
	q, err := e.Snapshot(ctx)
	if err != nil || len(q) != 1 || q[0].Price != decimal("100") || !q[0].Time.Equal(baseTime.Add(time.Minute)) {
		t.Fatal(q, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = open()
	r = submit(t, e, correction, liveTick("d", "99", 2))
	if r.Duplicates != 1 {
		t.Fatal(r)
	}
	a, err := e.UserAlerts(ctx, "sma", time.Time{})
	if err != nil || len(a) != 1 || a[0].Values["sma.1min.sma"] != float64(110) {
		t.Fatalf("want SMA(120,100) = 110, got %+v, %v", a, err)
	}
	if a, err := e.UserAlerts(ctx, "price", time.Time{}); err != nil || len(a) != 0 {
		t.Fatal("correction fired a price rule", a, err)
	}
}

func TestCorrectionDoesNotReplayCrossings(t *testing.T) {
	e := openTest(t, Options{})
	addDefinition(t, e, "cross", `{"name":"cross","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"crosses_above","right":{"value":100}}}`)
	submit(t, e, liveTick("a", "90", 0), liveTick("b", "98", 1), liveTick("fix", "120", 0), liveTick("c", "99", 1),
		liveTick("d", "101", 2), liveTick("e", "103", 3))
	a, err := e.UserAlerts(t.Context(), "cross", time.Time{})
	if err != nil || len(a) != 1 || a[0].TriggeredAt != baseTime.Add(3*time.Minute).Format(time.RFC3339Nano) {
		t.Fatalf("only the new crossing should fire: %+v, %v", a, err)
	}
}
