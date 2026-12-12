// Package domain defines the wire contract and exact decimal arithmetic.
package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const Scale int64 = 100_000_000

// Decimal is an exact signed fixed-point value with eight fractional digits.
// JSON accepts a number or string and always emits a string to preserve precision.
type Decimal int64

// big.Rat also accepts fractions and non-decimal bases. Limit the input
// grammar and exponent before doing arbitrary-precision arithmetic.
var decimalPattern = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?(?:[eE]([+-]?[0-9]+))?$`)

func ParseDecimal(s string) (Decimal, error) {
	if len(s) > 128 {
		return 0, errors.New("decimal is too long")
	}
	match := decimalPattern.FindStringSubmatch(s)
	if match == nil {
		return 0, errors.New("invalid decimal")
	}
	if match[1] != "" {
		exp, err := strconv.Atoi(match[1])
		if err != nil || exp < -128 || exp > 128 {
			return 0, errors.New("decimal exponent out of range")
		}
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, errors.New("invalid decimal")
	}
	r.Mul(r, new(big.Rat).SetInt64(Scale))
	if !r.IsInt() {
		return 0, errors.New("decimal exceeds eight fractional digits")
	}
	if !r.Num().IsInt64() {
		return 0, errors.New("decimal overflows fixed-point range")
	}
	return Decimal(r.Num().Int64()), nil
}

func (d Decimal) String() string {
	n := big.NewInt(int64(d))
	negative := n.Sign() < 0
	n.Abs(n)
	q, r := new(big.Int), new(big.Int)
	q.QuoRem(n, big.NewInt(Scale), r)
	s := q.String()
	if r.Sign() != 0 {
		s += "." + strings.TrimRight(fmt.Sprintf("%08d", r.Int64()), "0")
	}
	if negative {
		s = "-" + s
	}
	return s
}

func (d Decimal) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }
func (d *Decimal) UnmarshalJSON(b []byte) error {
	if d == nil {
		return errors.New("nil decimal receiver")
	}
	b = bytes.TrimSpace(b)
	var s string
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	} else {
		s = string(b)
	}
	v, err := ParseDecimal(s)
	if err != nil {
		return err
	}
	*d = v
	return nil
}

type Tick struct {
	ID         string    `json:"id"`
	Source     string    `json:"source"`
	Instrument string    `json:"instrument"`
	Price      Decimal   `json:"price"`
	Time       time.Time `json:"time"`
	Sequence   uint64    `json:"sequence,omitempty"`
	// ReceivedAt is captured before the WebSocket queue. It is local metadata,
	// excluded from the wire format and from the replay fingerprint.
	ReceivedAt time.Time `json:"-"`
}

func (t Tick) TriggerTime() time.Time {
	if t.Source == "twelvedata" && !t.ReceivedAt.IsZero() {
		return t.ReceivedAt.UTC()
	}
	return t.Time.UTC()
}

func validID(s string, max int) bool {
	if s == "" || len(s) > max || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func ValidInstrument(s string) bool {
	if !validID(s, 128) || strings.ToUpper(s) != s {
		return false
	}
	for _, r := range s {
		if r < 32 || r > 126 || r == '"' || r == '\\' {
			return false
		}
	}
	return true
}

func (t Tick) Validate() error {
	if !validID(t.ID, 256) {
		return errors.New("id must contain 1..256 bytes without control characters")
	}
	if !validID(t.Source, 64) {
		return errors.New("source must contain 1..64 label characters")
	}
	for _, r := range t.Source {
		valid := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._:-", r)
		if !valid {
			return errors.New("source contains an invalid label character")
		}
	}
	if !ValidInstrument(t.Instrument) {
		return errors.New("instrument must be uppercase printable ASCII, <=128 characters")
	}
	if t.Price <= 0 {
		return errors.New("price must be positive")
	}
	if t.Time.IsZero() || t.Time.UTC().Year() < 1970 || t.Time.UTC().Year() > 9999 {
		return errors.New("time must be in years 1970..9999")
	}
	return nil
}

const (
	Above       = "above"
	Below       = "below"
	CrossUp     = "cross_up"
	CrossDown   = "cross_down"
	PercentUp   = "percent_up"
	PercentDown = "percent_down"
	Once        = "once"
	Edge        = "edge"
)

type Rule struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	Instrument      string    `json:"instrument"`
	Kind            string    `json:"kind"`
	Threshold       Decimal   `json:"threshold,omitempty"`
	ChangeBPS       int64     `json:"change_bps,omitempty"`
	WindowSeconds   int64     `json:"window_seconds,omitempty"`
	Mode            string    `json:"mode"`
	CooldownSeconds int64     `json:"cooldown_seconds,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

func (r Rule) Validate() error {
	if !validID(r.ID, 128) {
		return errors.New("rule id must contain 1..128 bytes without control characters")
	}
	if !validID(r.Name, 200) {
		return errors.New("rule name must contain 1..200 bytes")
	}
	if !ValidInstrument(r.Instrument) {
		return errors.New("invalid rule instrument")
	}
	if r.Mode != Once && r.Mode != Edge {
		return errors.New("mode must be once or edge")
	}
	if r.CooldownSeconds < 0 || r.CooldownSeconds > 86400 {
		return errors.New("cooldown_seconds must be between 0 and 86400")
	}
	switch r.Kind {
	case Above, Below, CrossUp, CrossDown:
		if r.Threshold <= 0 {
			return errors.New("threshold must be positive")
		}
		if r.ChangeBPS != 0 || r.WindowSeconds != 0 {
			return errors.New("threshold rules cannot specify change_bps or window_seconds")
		}
	case PercentUp, PercentDown:
		if r.ChangeBPS <= 0 || r.ChangeBPS > 1_000_000 {
			return errors.New("change_bps must be in 1..1000000")
		}
		if r.Kind == PercentDown && r.ChangeBPS >= 10_000 {
			return errors.New("percent_down change_bps must be less than 10000")
		}
		if r.WindowSeconds < 1 || r.WindowSeconds > 86400 {
			return errors.New("window_seconds must be in 1..86400")
		}
		if r.Threshold != 0 {
			return errors.New("percent rules cannot specify threshold")
		}
	default:
		return errors.New("unknown rule kind")
	}
	return nil
}

type RuleView struct {
	Rule
	FiredCount  uint64     `json:"fired_count"`
	Spent       bool       `json:"spent"`
	LastFiredAt *time.Time `json:"last_fired_at,omitempty"`
}

type Alert struct {
	Cursor     uint64    `json:"cursor"`
	ID         string    `json:"id"`
	RuleID     string    `json:"rule_id"`
	Instrument string    `json:"instrument"`
	Kind       string    `json:"kind"`
	Price      Decimal   `json:"price"`
	Time       time.Time `json:"time"`
	CreatedAt  time.Time `json:"created_at"`
	TickID     string    `json:"tick_id"`
	Source     string    `json:"source"`
	Reason     string    `json:"reason"`
}

type TickResult struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type BatchResult struct {
	Accepted   int          `json:"accepted"`
	Duplicates int          `json:"duplicates"`
	Stale      int          `json:"stale"`
	Alerts     int          `json:"alerts"`
	LastCursor uint64       `json:"last_cursor"`
	Results    []TickResult `json:"results"`
}

type Quote struct {
	Source     string    `json:"source"`
	Instrument string    `json:"instrument"`
	Price      Decimal   `json:"price"`
	Time       time.Time `json:"time"`
	Sequence   uint64    `json:"sequence,omitempty"`
}

type OutboxItem struct {
	Alert Alert `json:"alert"`
	DeliveryUpdate
}

type DeliveryUpdate struct {
	Attempts      int       `json:"attempts"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	Delivered     bool      `json:"delivered"`
	Dead          bool      `json:"dead"`
	LastError     string    `json:"last_error,omitempty"`
}
