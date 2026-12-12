package rules

import (
	"math"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

// Series keeps only the unfinished candle and the rolling state for one
// indicator. The engine shares it between users with identical parameters.
type Series struct {
	Start                    time.Time
	Close                    float64
	Last                     float64
	Count                    int
	Window                   []float64 `json:",omitempty"`
	Sum, Squares, Gain, Loss float64
	Fast, Slow, Signal       average
	Value                    float64
	Ready                    bool
}

type average struct {
	Samples int
	Value   float64
}

// Seed an exponential average with the first period's arithmetic mean.
func (a *average) add(x float64, period int) bool {
	a.Samples++
	if a.Samples <= period {
		a.Value += (x - a.Value) / float64(a.Samples)
	} else {
		a.Value += (x - a.Value) * 2 / float64(period+1)
	}
	return a.Samples >= period
}

func (ind Indicator) Duration() time.Duration {
	switch ind.Interval {
	case "1min":
		return time.Minute
	case "5min":
		return 5 * time.Minute
	case "1h":
		return time.Hour
	default:
		return 24 * time.Hour
	}
}

func (s *Series) ClosesAt(ind Indicator, when time.Time) bool {
	return !s.Start.IsZero() && when.Truncate(ind.Duration()).After(s.Start)
}

func (s *Series) Tick(ind Indicator, when time.Time, price domain.Decimal) {
	if s.ClosesAt(ind, when) {
		s.AddClose(ind, s.Close)
	}
	s.Start = when.Truncate(ind.Duration())
	s.Close = float64(price) / float64(domain.Scale)
}

func (s *Series) AddClose(ind Indicator, x float64) {
	before := s.Last
	s.Last = x
	s.Count++
	n := ind.Period
	switch ind.Name {
	case "sma", "bbands", "roc":
		if len(s.Window) == n {
			i := (s.Count - 1) % n
			old := s.Window[i]
			s.Sum -= old
			s.Squares -= old * old
			s.Window[i] = x
			if ind.Name == "roc" {
				s.Ready = old != 0
				if s.Ready {
					s.Value = (x/old - 1) * 100
				}
				return
			}
		} else {
			s.Window = append(s.Window, x)
		}
		if ind.Name == "roc" {
			return
		}
		s.Sum += x
		s.Squares += x * x
		if s.Count < n {
			return
		}
		s.Ready = true
		s.Value = s.Sum / float64(n)
		if ind.Name == "bbands" {
			sd := math.Sqrt(max(0, s.Squares/float64(n)-s.Value*s.Value))
			switch ind.Output {
			case "upper_band":
				s.Value += ind.Up * sd
			case "lower_band":
				s.Value -= ind.Down * sd
			}
		}
	case "ema":
		s.Ready = s.Fast.add(x, n)
		s.Value = s.Fast.Value
	case "rsi":
		if s.Count == 1 {
			return
		}
		gain, loss := max(0, x-before), max(0, before-x)
		weight := float64(min(n, s.Count-1))
		s.Gain += (gain - s.Gain) / weight
		s.Loss += (loss - s.Loss) / weight
		s.Ready = s.Count > n
		s.Value = 0
		if s.Gain+s.Loss > 0 {
			s.Value = 100 * s.Gain / (s.Gain + s.Loss)
		}
	case "macd":
		if s.Count > ind.Slow-ind.Fast {
			s.Fast.add(x, ind.Fast)
		}
		if !s.Slow.add(x, ind.Slow) {
			return
		}
		diff := s.Fast.Value - s.Slow.Value
		s.Ready = s.Signal.add(diff, ind.Signal)
		switch ind.Output {
		case "macd_signal":
			s.Value = s.Signal.Value
		case "macd_hist":
			s.Value = diff - s.Signal.Value
		default:
			s.Value = diff
		}
	}
}
