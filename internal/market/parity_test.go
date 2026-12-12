package market

import (
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/rules"
)

// Opt in explicitly. One price series and six indicator queries per interval.
func TestLiveIndicatorParity(t *testing.T) {
	if os.Getenv("PULSE_TEST_LIVE") != "1" {
		t.Skip("set PULSE_TEST_LIVE=1 to compare closed candles with Twelve Data")
	}
	key := os.Getenv("PULSE_TD_API_KEY")
	if key == "" {
		t.Fatal("PULSE_TD_API_KEY is required")
	}
	const symbol = "BTC/USD"
	client := New(key)
	for _, interval := range []string{"1min", "5min", "1h"} {
		t.Run(interval, func(t *testing.T) {
			now := time.Now().UTC()
			prices, err := client.series(t.Context(), symbol, "time_series", interval, 500, nil, now.Add(time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"sma", "ema", "rsi", "roc", "macd", "bbands"} {
				t.Run(name, func(t *testing.T) {
					params := map[string]any{"interval": interval, "name": name}
					switch name {
					case "macd":
						params["fast_period"], params["slow_period"], params["signal_period"] = "12", "26", "9"
					case "bbands":
						params["time_period"] = "20"
					default:
						params["time_period"] = "14"
					}
					var r rules.Rule
					r.Name, r.Symbols = name, []string{symbol}
					r.Condition = rules.Condition{Left: &rules.Operand{Indicator: params}, Op: "gt", Right: &rules.Operand{Price: &struct{}{}}}
					if err := r.Compile(); err != nil {
						t.Fatal(err)
					}
					for _, ind := range r.Indicators {
						checkIndicator(t, client, symbol, ind, prices, now)
					}
				})
			}
		})
	}
}

func checkIndicator(t *testing.T, client *Client, symbol string, ind rules.Indicator, prices []row, now time.Time) {
	t.Helper()
	refs, err := client.series(t.Context(), symbol, ind.Name, ind.Interval, 10, ind.Params, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	output := ind.Output
	if output == "" {
		output = ind.Name
	}
	var series rules.Series
	got := map[string]float64{}
	for _, p := range prices {
		start, err := time.Parse(time.DateTime, fmt.Sprint(p["datetime"]))
		if err != nil {
			t.Fatal(err)
		}
		close, ok := number(p["close"])
		if !ok {
			t.Fatalf("missing close on %s", start)
		}
		if start.Add(ind.Duration()).After(now) {
			continue
		}
		series.AddClose(ind, close)
		if series.Ready {
			got[start.Format(time.DateTime)] = series.Value
		}
	}
	checked := 0
	for _, ref := range refs {
		date := fmt.Sprint(ref["datetime"])
		v, ok := got[date]
		if !ok {
			continue
		}
		want, ok := number(ref[output])
		if !ok {
			t.Fatalf("missing %s on %s", output, date)
		}
		if math.Abs(v-want) > max(1e-8, math.Abs(want)*0.005) {
			t.Errorf("%s on %s: got %.9g, want %.9g within 0.5%%", output, date, v, want)
		}
		checked++
	}
	if checked < 5 {
		t.Errorf("only %d matching closed candles", checked)
	}
}
