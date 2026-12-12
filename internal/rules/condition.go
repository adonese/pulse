// Package rules evaluates the same condition tree on ticks and daily observations.
package rules

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

type Definition struct {
	Name      string    `json:"name"`
	Symbols   []string  `json:"symbols"`
	Condition Condition `json:"condition"`
}

type Rule struct {
	ID string `json:"rule_id"`
	Definition
	User       string               `json:"-"`
	Daily      bool                 `json:"-"`
	Indicators map[string]Indicator `json:"-"`
	Fields     []string             `json:"-"`
}

type Condition struct {
	News  *struct{}   `json:"news,omitempty"`
	All   []Condition `json:"all,omitempty"`
	Any   []Condition `json:"any,omitempty"`
	Left  *Operand    `json:"left,omitempty"`
	Op    string      `json:"op,omitempty"`
	Right *Operand    `json:"right,omitempty"`
	test  comparison
}

// Both daily and stream rules compile the operator once. Only crossings
// need a second comparison, using the previous observation of both operands.
type comparison struct {
	current, previous func(int) bool
}

func greater(d int) bool { return d > 0 }
func atLeast(d int) bool { return d >= 0 }
func less(d int) bool    { return d < 0 }
func atMost(d int) bool  { return d <= 0 }

var operators = map[string]comparison{
	"gt":            {current: greater},
	"gte":           {current: atLeast},
	"lt":            {current: less},
	"lte":           {current: atMost},
	"crosses_above": {current: greater, previous: atMost},
	"crosses_below": {current: less, previous: atLeast},
}

type Operand struct {
	Price     *struct{}      `json:"price,omitempty"`
	Value     *json.Number   `json:"value,omitempty"`
	Indicator map[string]any `json:"indicator,omitempty"`
	Field     string         `json:"field,omitempty"`
	key       string
	number    float64
	exact     *domain.Decimal
}

type Indicator struct {
	Name, Interval, Output     string
	Params                     map[string]string
	Period, Fast, Slow, Signal int
	Up, Down                   float64
}

type Alert struct {
	ID          string         `json:"alert_id,omitempty"`
	RuleID      string         `json:"rule_id,omitempty"`
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	DetectedAt  *time.Time     `json:"detected_at,omitempty"`
	Values      map[string]any `json:"values"`
}

var identifier = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)
var pathPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*(\.[a-zA-Z0-9_-]+)+$`)

func IsEval(s string) bool { return strings.HasPrefix(s, "EVAL:") }

func (r *Rule) Compile() error { return compiler{Rule: r}.compileRule() }

// Restore lets earlier databases open and rules be deleted even if their
// output would now fail validation. New rules and backtests use Compile.
func (r *Rule) Restore() error { return compiler{Rule: r, stored: true}.compileRule() }

type compiler struct {
	*Rule
	stored bool
}

func (r compiler) compileRule() error {
	if strings.TrimSpace(r.Name) == "" || len(r.Name) > 200 {
		return errors.New("name must contain 1-200 bytes")
	}
	if len(r.Symbols) == 0 {
		return errors.New("symbols must contain at least one symbol")
	}
	seen := map[string]bool{}
	for i, s := range r.Symbols {
		s = strings.ToUpper(strings.TrimSpace(s))
		if !domain.ValidInstrument(s) || strings.ContainsAny(s, ",") || s == "EVAL:" || seen[s] {
			return fmt.Errorf("symbols[%d] is invalid or duplicated", i)
		}
		seen[s] = true
		r.Symbols[i] = s
	}
	r.Indicators = map[string]Indicator{}
	r.Fields = nil
	r.Daily = false
	if c := r.Condition; c.News != nil {
		if c.Left != nil || c.Right != nil || c.Op != "" || c.All != nil || c.Any != nil {
			return errors.New("news must be a standalone condition")
		}
		r.Daily = true
	} else if err := r.compile(&r.Condition); err != nil {
		return err
	}
	for _, ind := range r.Indicators {
		if r.Daily && ind.Interval != "1day" {
			return errors.New("cannot combine intraday indicators with daily indicators or fields")
		}
	}
	if r.Daily {
		for _, s := range r.Symbols {
			if IsEval(s) {
				return errors.New("EVAL symbols only support stream rules")
			}
		}
	}
	return nil
}

func (r compiler) compile(c *Condition) error {
	if c.News != nil {
		return errors.New("news must be a standalone condition")
	}
	if c.All != nil || c.Any != nil {
		if c.Left != nil || c.Right != nil || c.Op != "" || (c.All != nil && c.Any != nil) {
			return errors.New("choose one of all, any or a comparison")
		}
		group, name := c.All, "all"
		if c.Any != nil {
			group, name = c.Any, "any"
		}
		if len(group) == 0 {
			return fmt.Errorf("%s cannot be empty", name)
		}
		for i := range group {
			if err := r.compile(&group[i]); err != nil {
				return fmt.Errorf("%s[%d]: %w", name, i, err)
			}
		}
		return nil
	}
	var ok bool
	c.test, ok = operators[c.Op]
	if !ok {
		return fmt.Errorf("unsupported operator %q", c.Op)
	}
	if err := r.operand(c.Left); err != nil {
		return fmt.Errorf("left: %w", err)
	}
	if err := r.operand(c.Right); err != nil {
		return fmt.Errorf("right: %w", err)
	}
	return nil
}

func (r compiler) operand(o *Operand) error {
	if o == nil {
		return errors.New("operand is required")
	}
	n := 0
	for _, present := range []bool{o.Value != nil, o.Price != nil, o.Field != "", o.Indicator != nil} {
		if present {
			n++
		}
	}
	if n != 1 {
		return errors.New("specify exactly one of price, value, indicator or field")
	}
	switch {
	case o.Value != nil:
		v, err := o.Value.Float64()
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("expected a finite number")
		}
		o.number = v
		if d, err := domain.ParseDecimal(o.Value.String()); err == nil {
			o.exact = &d
		}
	case o.Field != "":
		if !pathPattern.MatchString(o.Field) {
			return errors.New("field must be an endpoint followed by a dotted path")
		}
		o.key = o.Field
		r.Fields = append(r.Fields, o.key)
		r.Daily = true
	case o.Indicator != nil:
		ind, err := r.parseIndicator(o.Indicator)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(o.Indicator)
		if err != nil {
			return err
		}
		o.key = string(raw)
		r.Indicators[o.key] = ind
		if ind.Interval == "1day" {
			r.Daily = true
		}
	}
	return nil
}

// Twelve Data /technical_indicators output_values, with the default first.
// All other indicators have a single line named after the endpoint.
var indicatorOutputs = map[string][]string{
	"aroon":                        {"aroon_up", "aroon_down"},
	"bbands":                       {"upper_band", "middle_band", "lower_band"},
	"heikinashicandles":            {"heikinopens", "heikinhighs", "heikinlows", "heikincloses"},
	"ht_phasor":                    {"in_phase", "quadrature"},
	"ht_sine":                      {"ht_sine", "ht_leadsine"},
	"ichimoku":                     {"tenkan_sen", "kijun_sen", "senkou_span_a", "senkou_span_b", "chikou_span"},
	"keltner":                      {"upper_line", "middle_line", "lower_line"},
	"kst":                          {"kst", "kst_signal"},
	"macd":                         {"macd", "macd_signal", "macd_hist"},
	"macd_slope":                   {"macd_slope", "macd_signal_slope", "macd_hist_slope"},
	"macdext":                      {"macd", "macd_signal", "macd_hist"},
	"mama":                         {"mama", "fama"},
	"maxindex":                     {"maxidx"},
	"minindex":                     {"minidx"},
	"minmax":                       {"min", "max"},
	"minmaxindex":                  {"minidx", "maxidx"},
	"pivot_points_hl":              {"pivot_point_h", "pivot_point_l"},
	"stoch":                        {"slow_k", "slow_d"},
	"stochf":                       {"fast_k", "fast_d"},
	"stochrsi":                     {"fast_k", "fast_d"},
	"supertrend_heikinashicandles": {"supertrend", "heikinopens", "heikinhighs", "heikinlows", "heikincloses"},
}

func (r compiler) parseIndicator(raw map[string]any) (Indicator, error) {
	var ind Indicator
	ind.Name, _ = raw["name"].(string)
	ind.Interval, _ = raw["interval"].(string)
	if !identifier.MatchString(ind.Name) {
		return ind, errors.New("invalid indicator name")
	}
	lines := indicatorOutputs[ind.Name]
	if lines == nil {
		lines = []string{ind.Name}
	}
	ind.Output = lines[0]
	if supplied, present := raw["output"]; present {
		line, ok := supplied.(string)
		if ok && slices.Contains(lines, line) {
			ind.Output = line
		} else if !r.stored {
			return ind, fmt.Errorf("invalid output for %s, choose from %s", ind.Name, strings.Join(lines, ", "))
		}
	}
	switch ind.Interval {
	case "1min", "5min", "1h":
		switch ind.Name {
		case "sma", "ema", "rsi", "macd", "bbands", "roc":
		default:
			return ind, fmt.Errorf("unsupported stream indicator %q", ind.Name)
		}
	case "1day":
	default:
		return ind, fmt.Errorf("unsupported interval %q, use 1min, 5min, 1h or 1day", ind.Interval)
	}
	ind.Params = map[string]string{}
	for k, v := range raw {
		switch k {
		case "interval", "name", "output":
			continue
		case "apikey", "symbol", "outputsize", "order", "format", "timezone", "start_date", "end_date":
			return ind, fmt.Errorf("reserved indicator parameter %q", k)
		}
		if !identifier.MatchString(k) {
			return ind, fmt.Errorf("invalid indicator parameter %q", k)
		}
		switch v.(type) {
		case float64, string, json.Number, bool:
			ind.Params[k] = fmt.Sprint(v)
		default:
			return ind, fmt.Errorf("indicator parameter %s must be a scalar", k)
		}
	}
	ind.Period, ind.Fast, ind.Slow, ind.Signal = 14, 12, 26, 9
	if ind.Name == "bbands" {
		ind.Period = 20
	}
	ind.Up, ind.Down = 2, 2
	for k, dest := range map[string]*int{"time_period": &ind.Period, "fast_period": &ind.Fast, "slow_period": &ind.Slow, "signal_period": &ind.Signal} {
		if raw, ok := ind.Params[k]; ok {
			v, err := strconv.Atoi(raw)
			if err != nil || v < 1 || v > 5000 {
				return ind, fmt.Errorf("%s must be an integer in 1..5000", k)
			}
			*dest = v
		}
	}
	for k, dest := range map[string]*float64{"sd_up": &ind.Up, "sd_down": &ind.Down} {
		if raw, ok := ind.Params[k]; ok {
			v, err := strconv.ParseFloat(raw, 64)
			if err != nil || v < 0 || v > 100 || math.IsNaN(v) {
				return ind, fmt.Errorf("invalid %s", k)
			}
			*dest = v
		}
	}
	if ind.Interval != "1day" {
		if ind.Fast >= ind.Slow {
			return ind, errors.New("fast_period must be less than slow_period")
		}
		if series := ind.Params["series_type"]; series != "" && series != "close" {
			return ind, errors.New("stream indicators use close prices")
		}
	}
	return ind, nil
}

// Each crossing reads both operands at the same two observations, including
// branches skipped by short-circuit evaluation of a previous expression.
type Point struct {
	Price domain.Decimal
	Data  map[string]float64
}

func (o *Operand) read(p Point) (float64, bool) {
	switch {
	case o.Price != nil:
		return float64(p.Price) / float64(domain.Scale), true
	case o.Value != nil:
		return o.number, true
	default:
		v, ok := p.Data[o.key]
		return v, ok
	}
}

func (c *Condition) compare(p Point) (int, bool) {
	if c.Left.Price != nil && c.Right.exact != nil {
		return cmp.Compare(p.Price, *c.Right.exact), true
	}
	if c.Right.Price != nil && c.Left.exact != nil {
		return cmp.Compare(*c.Left.exact, p.Price), true
	}
	a, ok := c.Left.read(p)
	b, valid := c.Right.read(p)
	return cmp.Compare(a, b), ok && valid
}

func (c *Condition) Match(now Point, prev *Point) bool {
	if c.All != nil {
		for i := range c.All {
			if !c.All[i].Match(now, prev) {
				return false
			}
		}
		return true
	}
	if c.Any != nil {
		for i := range c.Any {
			if c.Any[i].Match(now, prev) {
				return true
			}
		}
		return false
	}
	diff, valid := c.compare(now)
	if !valid || !c.test.current(diff) {
		return false
	}
	if c.test.previous == nil {
		return true
	}
	if prev == nil {
		return false
	}
	old, valid := c.compare(*prev)
	return valid && c.test.previous(old)
}

func (r *Rule) Values(p Point) map[string]any {
	values := map[string]any{"price": json.Number(p.Price.String())}
	for key, ind := range r.Indicators {
		if v, ok := p.Data[key]; ok {
			values[ind.Name+"."+ind.Interval+"."+ind.Output] = v
		}
	}
	for _, field := range r.Fields {
		if v, ok := p.Data[field]; ok {
			values[field] = v
		}
	}
	return values
}
