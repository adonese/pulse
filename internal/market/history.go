package market

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
	"github.com/adonese/pulse/internal/rules"
)

type row map[string]any

func number(v any) (float64, bool) {
	n, err := strconv.ParseFloat(fmt.Sprint(v), 64)
	return n, err == nil && !math.IsNaN(n) && !math.IsInf(n, 0)
}

func field(data []byte, path string) (float64, bool) {
	var current any
	if err := json.Unmarshal(data, &current); err != nil {
		return 0, false
	}
	for _, part := range strings.Split(path, ".") {
		switch v := current.(type) {
		case map[string]any:
			current = v[part]
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(v) {
				return 0, false
			}
			current = v[i]
		default:
			return 0, false
		}
	}
	return number(current)
}

func (c *Client) series(ctx context.Context, symbol, endpoint, interval string, size int, params map[string]string, expires time.Time) ([]row, error) {
	query := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(size)}, "order": {"desc"}, "dp": {"8"}}
	if interval != "1day" {
		query.Set("timezone", "UTC")
	}
	for key, v := range params {
		query.Set(key, v)
	}
	body, err := c.get(ctx, endpoint, query, expires)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", symbol, endpoint, err)
	}
	var response struct {
		Values []row `json:"values"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&response); err != nil || response.Values == nil {
		return nil, fmt.Errorf("missing %s data for %s", endpoint, symbol)
	}
	slices.SortFunc(response.Values, func(a, b row) int { return strings.Compare(fmt.Sprint(a["datetime"]), fmt.Sprint(b["datetime"])) })
	return response.Values, nil
}

func (c *Client) Warmup(ctx context.Context, r rules.Rule) (engine.Warmup, error) {
	result := engine.Warmup{}
	now := time.Now().UTC()
	for _, sym := range r.Symbols {
		if rules.IsEval(sym) {
			continue
		}
		result[sym] = map[string][]engine.Candle{}
		for _, ind := range r.Indicators {
			if _, ok := result[sym][ind.Interval]; ok {
				continue
			}
			interval := ind.Duration()
			rows, err := c.series(ctx, sym, "time_series", ind.Interval, 5000, nil, now.Truncate(interval).Add(interval))
			if err != nil {
				return nil, err
			}
			closes := make([]engine.Candle, 0, len(rows))
			for _, row := range rows {
				t, err := time.Parse(time.DateTime, fmt.Sprint(row["datetime"]))
				close, ok := number(row["close"])
				if err == nil && ok && !t.Add(interval).After(now) {
					closes = append(closes, engine.Candle{Start: t, Close: close})
				}
			}
			result[sym][ind.Interval] = closes
		}
	}
	return result, nil
}

func (c *Client) Backtest(ctx context.Context, r rules.Rule, days int) ([]rules.Alert, error) {
	now := time.Now().UTC()
	startOfDay := now.Truncate(24 * time.Hour)
	alerts := []rules.Alert{}
	for _, sym := range r.Symbols {
		rows, err := c.daily(ctx, r, sym, days, startOfDay)
		if err != nil {
			return nil, err
		}
		first := max(0, len(rows)-days)
		var prev *rules.Point
		active := false
		for i := range rows {
			today := &rows[i]
			matched := r.Condition.Match(today.point, prev)
			if i >= first && matched && !active {
				alerts = append(alerts, rules.Alert{Symbol: sym, TriggeredAt: today.date, Values: r.Values(today.point)})
			}
			active, prev = matched, &today.point
		}
	}
	slices.SortStableFunc(alerts, func(a, b rules.Alert) int { return strings.Compare(a.TriggeredAt, b.TriggeredAt) })
	return alerts, nil
}

type day struct {
	date  string
	point rules.Point
}

func (c *Client) daily(ctx context.Context, r rules.Rule, symbol string, days int, today time.Time) ([]day, error) {
	expires := today.AddDate(0, 0, 1)
	size := max(100, days+2)
	candles, err := c.series(ctx, symbol, "time_series", "1day", size, nil, expires)
	if err != nil {
		return nil, err
	}
	closed := make([]day, 0, len(candles))
	dates := map[string]map[string]float64{}
	for _, candle := range candles {
		date, _ := candle["datetime"].(string)
		if date == "" || date >= today.Format(time.DateOnly) {
			continue
		}
		price, err := domain.ParseDecimal(fmt.Sprint(candle["close"]))
		if err != nil {
			return nil, fmt.Errorf("invalid daily close for %s on %s", symbol, date)
		}
		dates[date] = map[string]float64{}
		closed = append(closed, day{date, rules.Point{Price: price, Data: dates[date]}})
	}
	for key, ind := range r.Indicators {
		rows, err := c.series(ctx, symbol, ind.Name, "1day", size, ind.Params, expires)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			date, _ := row["datetime"].(string)
			if v, ok := number(row[ind.Output]); ok && dates[date] != nil {
				dates[date][key] = v
			}
		}
	}
	for _, name := range r.Fields {
		endpoint, path, _ := strings.Cut(name, ".")
		body, err := c.get(ctx, endpoint, url.Values{"symbol": {symbol}}, expires)
		if errors.Is(err, errUnavailable) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if v, ok := field(body, path); ok {
			for _, values := range dates {
				values[name] = v
			}
		}
	}
	return closed, nil
}
