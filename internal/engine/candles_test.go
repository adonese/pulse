package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/rules"
	bolt "go.etcd.io/bbolt"
)

func storedMarket(t *testing.T, e *Engine, sym string) *market {
	t.Helper()
	var m *market
	if err := e.view(t.Context(), func(tx *bolt.Tx) error {
		var err error
		m, err = readMarket(tx, sym)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCorrectionMatchesOrderedCloses(t *testing.T) {
	e := openTest(t, Options{})
	// Warm two identical markets. One gets the right close at once, the
	// other gets both a history correction and a late live correction.
	symbols := []string{"BTC/USD", "ETH/USD"}
	warm := Warmup{}
	for _, sym := range symbols {
		warm[sym] = map[string][]Candle{}
		for i := range 5000 {
			close := float64(90 + i%13)
			if i == 4998 && sym == "ETH/USD" {
				close = 125
			}
			warm[sym]["1min"] = append(warm[sym]["1min"], Candle{Start: baseTime.Add(time.Duration(i-5000) * time.Minute), Close: close})
		}
	}
	var def rules.Definition
	def.Name, def.Symbols = "all stream indicators", symbols
	for _, name := range []string{"sma", "ema", "rsi", "roc", "bbands", "macd"} {
		params := map[string]any{"name": name, "interval": "1min", "time_period": 5}
		if name == "macd" {
			params["output"] = "macd_signal"
		}
		def.Condition.Any = append(def.Condition.Any, rules.Condition{Left: &rules.Operand{Indicator: params}, Op: "gt", Right: &rules.Operand{Price: &struct{}{}}})
	}
	id, err := e.CreateRule(t.Context(), "user", def, warm)
	if err != nil {
		t.Fatal(err)
	}
	var ticks []domain.Tick
	for i, p := range []string{"110", "91", "99", "108", "96"} {
		btc := liveTick(fmt.Sprint(i), p, i)
		eth := btc
		eth.Instrument = "ETH/USD@TEST"
		if i == 1 {
			eth.Price = decimal("122")
		}
		ticks = append(ticks, btc, eth)
	}
	ticks = append(ticks, liveTick("warm", "125", -2), liveTick("early", "93", 1), liveTick("latest", "122", 1))
	if r := submit(t, e, ticks...); r.Stale != 0 {
		t.Fatal(r)
	}
	got, want := storedMarket(t, e, "BTC/USD"), storedMarket(t, e, "ETH/USD")
	if len(got.Previous.Data) != 6 || !reflect.DeepEqual(got, want) {
		t.Fatalf("corrected %+v, ordered %+v", got.Previous, want.Previous)
	}
	if err := e.DeleteUserRule(t.Context(), "user", id); err != nil {
		t.Fatal(err)
	}
	if err := e.view(t.Context(), func(tx *bolt.Tx) error {
		if k, _ := tx.Bucket(bCandles).Cursor().First(); k != nil {
			return errors.New("indicator history leaked after deletion")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCorrectionOnlyChangesClosingMinuteOfEachInterval(t *testing.T) {
	e := openTest(t, Options{})
	for _, interval := range []string{"1min", "5min", "1h"} {
		addDefinition(t, e, "a", fmt.Sprintf(`{"name":"sma","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":%q,"time_period":1}},"op":"gt","right":{"value":0}}}`, interval))
	}
	// 08:12 and 08:13 belong to the same five-minute candle. 08:14 has
	// no tick, so the close at 08:13 is shared by the 1m and 5m series.
	submit(t, e, liveTick("a", "90", 0), liveTick("b", "100", 1), liveTick("c", "110", 3), liveTick("early", "180", 0))
	check := func(want float64) {
		t.Helper()
		m := storedMarket(t, e, "BTC/USD")
		for key, s := range m.Series {
			var ind map[string]any
			if err := json.Unmarshal([]byte(key), &ind); err != nil {
				t.Fatal(err)
			}
			if ind["interval"] == "1h" {
				if s.Ready || s.Count != 0 || s.Close != 110 {
					t.Fatalf("hourly candle advanced: %+v", s)
				}
			} else if s.Value != want || s.Close != 110 {
				t.Fatalf("want close %v for %s, got %+v", want, key, s)
			}
		}
	}
	check(100)
	fix := liveTick("fix", "120", 1)
	e.beforeCommit = func() error { return errors.New("injected failure") }
	if _, err := e.Submit(t.Context(), []domain.Tick{fix}); err == nil {
		t.Fatal("wanted rollback")
	}
	e.beforeCommit = nil
	check(100)
	submit(t, e, fix)
	check(120)
}

func TestRestoreRuleWithLegacyOutput(t *testing.T) {
	e := openTest(t, Options{})
	legacy := []byte(`{"rule_id":"old","name":"legacy","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"macd","interval":"1day","output":"unknown"}},"op":"gt","right":{"value":0}}}`)
	if err := e.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(bUserRules).Put(userKey("a", "old"), legacy); err != nil {
			return err
		}
		return e.loadUsers(tx)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.UserRule(t.Context(), "a", "old"); !errors.Is(err, ErrValidation) {
		t.Fatal("legacy backtest ran with invalid output", err)
	}
	if err := e.DeleteUserRule(t.Context(), "a", "old"); err != nil {
		t.Fatal(err)
	}
}

func TestFirstLiveFrameCanCorrectWarmup(t *testing.T) {
	e := openTest(t, Options{})
	var def rules.Definition
	if err := json.Unmarshal([]byte(`{"name":"warm","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}}`), &def); err != nil {
		t.Fatal(err)
	}
	warm := Warmup{"BTC/USD": {"1min": {
		{Start: baseTime.Add(-2 * time.Minute), Close: 90},
		{Start: baseTime.Add(-time.Minute), Close: 100},
	}}}
	if _, err := e.CreateRule(t.Context(), "a", def, warm); err != nil {
		t.Fatal(err)
	}
	submit(t, e, liveTick("fix", "120", -1))
	if quotes, err := e.Snapshot(t.Context()); err != nil || len(quotes) != 0 {
		t.Fatal("warm-up correction published a quote", quotes, err)
	}
	submit(t, e, liveTick("first", "105", 0))
	a, err := e.UserAlerts(t.Context(), "a", time.Time{})
	if err != nil || len(a) != 1 || a[0].TriggeredAt != baseTime.Format(time.RFC3339Nano) || a[0].Values["sma.1min.sma"] != float64(105) {
		t.Fatalf("first live tick should see SMA(90,120) = 105: %+v %v", a, err)
	}
}
