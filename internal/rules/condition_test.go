package rules

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/adonese/pulse/internal/domain"
)

func TestCrossingsUseBothObservationsAndIgnoreMissingFields(t *testing.T) {
	var r Rule
	if err := json.Unmarshal([]byte(`{"name":"example","symbols":["aapl"],"condition":{"any":[{"left":{"price":{}},"op":"gte","right":{"value":200}},{"left":{"price":{}},"op":"crosses_above","right":{"field":"statistics.price"}}]}}`), &r); err != nil {
		t.Fatal(err)
	}
	if err := r.Compile(); err != nil {
		t.Fatal(err)
	}
	point := func(price int64, other float64) Point {
		return Point{Price: domain.Decimal(price * domain.Scale), Data: map[string]float64{"statistics.price": other}}
	}
	prev := point(100, 100)
	if !r.Condition.Match(point(99, 98), &prev) {
		t.Fatal("right operand moved below price")
	}
	prev.Data = nil
	if r.Condition.Match(point(101, 99), &prev) {
		t.Fatal("crossed without a prior value")
	}
	if r.Condition.Match(point(101, 99), nil) {
		t.Fatal("crossed on first observation")
	}
	if !r.Condition.Match(point(200, 201), nil) {
		t.Fatal("inclusive comparison missed equality")
	}
}

func TestIndicatorsOnClosedCandles(t *testing.T) {
	for _, test := range []struct {
		name, output string
		want         float64
	}{
		{"sma", "sma", 4}, {"ema", "ema", 4}, {"rsi", "rsi", 100}, {"roc", "roc", 150},
		{"bbands", "middle_band", 4}, {"bbands", "lower_band", 4 - 2*math.Sqrt(2.0/3)}, {"bbands", "upper_band", 4 + 2*math.Sqrt(2.0/3)},
		{"macd", "macd", 0.5}, {"macd", "macd_signal", 0.5}, {"macd", "macd_hist", 0},
	} {
		t.Run(test.output, func(t *testing.T) {
			ind, err := (compiler{}).parseIndicator(map[string]any{"name": test.name, "interval": "5min", "time_period": float64(3), "fast_period": float64(2), "slow_period": float64(3), "signal_period": float64(2), "output": test.output})
			if err != nil {
				t.Fatal(err)
			}
			var s Series
			for _, v := range []float64{1, 2, 3, 4, 5} {
				s.AddClose(ind, v)
			}
			if !s.Ready || math.Abs(s.Value-test.want) > 1e-9 {
				t.Fatalf("got %v want %v", s.Value, test.want)
			}
		})
	}
}

func TestComparisonBoundaries(t *testing.T) {
	for _, tc := range []struct {
		op                  string
		below, equal, above bool
	}{
		{"gt", false, false, true},
		{"gte", false, true, true},
		{"lt", true, false, false},
		{"lte", true, true, false},
		{"crosses_above", false, false, true},
		{"crosses_below", true, false, false},
	} {
		t.Run(tc.op, func(t *testing.T) {
			var r Rule
			if err := json.Unmarshal([]byte(`{"name":"boundary","symbols":["EVAL:X"],"condition":{"left":{"price":{}},"right":{"value":100}}}`), &r); err != nil {
				t.Fatal(err)
			}
			r.Condition.Op = tc.op
			if err := r.Compile(); err != nil {
				t.Fatal(err)
			}
			prev := Point{Price: domain.Decimal(100 * domain.Scale)}
			for i, want := range []bool{tc.below, tc.equal, tc.above} {
				now := Point{Price: prev.Price + domain.Decimal(i-1)}
				if got := r.Condition.Match(now, &prev); got != want {
					t.Errorf("at %s: got %v, want %v", now.Price, got, want)
				}
			}
		})
	}
}
