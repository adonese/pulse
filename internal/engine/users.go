package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/rules"
	bolt "go.etcd.io/bbolt"
)

var (
	bUserRules  = []byte("user_rules")
	bUserAlerts = []byte("user_alerts")
	bMarkets    = []byte("markets")
)

// watch is owned by the writer. A symbol's indicators are shared across rules.
type watch struct {
	rules      map[string]*rules.Rule
	indicators map[string]rules.Indicator
}

type market struct {
	LastMinute time.Time `json:",omitzero"`
	WarmUntil  time.Time `json:",omitzero"`
	Previous   rules.Point
	Series     map[string]*rules.Series
}

func userKey(user, id string) []byte    { return []byte(user + "\x00" + id) }
func position(id, symbol string) string { return "\x00" + id + "\x00" + symbol }

func (e *Engine) addWatch(r *rules.Rule) {
	e.userCount++
	if r.Daily {
		return
	}
	e.positions += len(r.Symbols)
	for _, symbol := range r.Symbols {
		w := e.watches[symbol]
		if w == nil {
			w = &watch{rules: map[string]*rules.Rule{}, indicators: map[string]rules.Indicator{}}
			e.watches[symbol] = w
		}
		w.rules[r.ID] = r
		for key, ind := range r.Indicators {
			w.indicators[key] = ind
		}
	}
}

func (e *Engine) loadUsers(tx *bolt.Tx) error {
	return tx.Bucket(bUserRules).ForEach(func(k, data []byte) error {
		var r rules.Rule
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		r.User, _, _ = strings.Cut(string(k), "\x00")
		if err := r.Restore(); err != nil {
			return err
		}
		e.addWatch(&r)
		return nil
	})
}

func (e *Engine) notifySymbols() {
	select {
	case e.changes <- struct{}{}:
	default:
	}
}

func (e *Engine) Changes() <-chan struct{} { return e.changes }

func (e *Engine) Symbols(ctx context.Context) ([]string, error) {
	var names []string
	err := e.write(ctx, func() error {
		for name := range e.watches {
			if !rules.IsEval(name) {
				names = append(names, strings.Replace(name, "@", ":", 1))
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	return names, nil
}

// Warmup contains only closed candles, oldest first. Fetch them outside the writer.
type Warmup map[string]map[string][]Candle

type Candle struct {
	Start time.Time
	Close float64
}

func (e *Engine) CreateRule(ctx context.Context, user string, def rules.Definition, warm Warmup) (string, error) {
	if user == "" || strings.ContainsRune(user, 0) || len(user) > 256 {
		return "", fmt.Errorf("%w: invalid user ID", ErrValidation)
	}
	// Own the condition tree and slices even when the caller stops waiting.
	data, err := json.Marshal(def)
	if err != nil {
		return "", err
	}
	r := rules.Rule{User: user, ID: rand.Text()}
	if err := json.Unmarshal(data, &r.Definition); err != nil {
		return "", err
	}
	if err := r.Compile(); err != nil {
		return "", fmt.Errorf("%w: %v", ErrValidation, err)
	}
	err = e.write(ctx, func() error {
		if len(e.rules)+e.userCount >= e.opts.MaxRules {
			return ErrCapacity
		}
		if !r.Daily && e.positions+len(r.Symbols) > e.opts.MaxRuleStates {
			return fmt.Errorf("%w: rule-symbol pairs", ErrCapacity)
		}
		err := e.db.Update(func(tx *bolt.Tx) error {
			if err := putJSON(tx.Bucket(bUserRules), userKey(user, r.ID), r); err != nil {
				return err
			}
			if r.Condition.News != nil {
				return putJSON(tx.Bucket(bNews), userKey(user, r.ID), e.opts.Clock().UTC())
			}
			for _, sym := range r.Symbols {
				if len(warm[sym]) == 0 || rules.IsEval(sym) {
					continue
				}
				m, err := readMarket(tx, sym)
				if err != nil {
					return err
				}
				for key, ind := range r.Indicators {
					if m.Series[key] != nil {
						continue
					}
					s := new(rules.Series)
					candles := warm[sym][ind.Interval]
					if err := seedSeries(tx, sym, key, s, ind, candles); err != nil {
						return err
					}
					if len(candles) > 0 {
						end := candles[len(candles)-1].Start.Add(ind.Duration())
						if end.After(m.WarmUntil) {
							m.WarmUntil = end
						}
					}
					m.Series[key] = s
				}
				if err := putJSON(tx.Bucket(bMarkets), []byte(sym), m); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		e.addWatch(&r)
		if !r.Daily {
			e.notifySymbols()
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return r.ID, nil
}

func (e *Engine) UserRules(ctx context.Context, user string) ([]rules.Rule, error) {
	result := []rules.Rule{}
	prefix := userKey(user, "")
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bUserRules).Cursor()
		for k, v := c.Seek(prefix); bytes.HasPrefix(k, prefix); k, v = c.Next() {
			var r rules.Rule
			if err := json.Unmarshal(v, &r); err != nil {
				return err
			}
			result = append(result, r)
		}
		return nil
	})
	return result, err
}

func (e *Engine) UserRule(ctx context.Context, user, id string) (rules.Rule, error) {
	var rule rules.Rule
	err := e.view(ctx, func(tx *bolt.Tx) error {
		raw := tx.Bucket(bUserRules).Get(userKey(user, id))
		if raw == nil {
			return ErrNotFound
		}
		return json.Unmarshal(raw, &rule)
	})
	if err != nil {
		return rule, err
	}
	rule.User = user
	if err := rule.Compile(); err != nil {
		return rule, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	return rule, nil
}

func (e *Engine) DeleteUserRule(ctx context.Context, user, id string) error {
	return e.write(ctx, func() error {
		var r rules.Rule
		stats := e.Stats()
		err := e.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(bUserRules)
			key := userKey(user, id)
			data := b.Get(key)
			if data == nil {
				return ErrNotFound
			}
			if err := json.Unmarshal(data, &r); err != nil {
				return err
			}
			if err := r.Restore(); err != nil {
				return err
			}
			if err := b.Delete(key); err != nil {
				return err
			}
			if r.Condition.News != nil {
				return tx.Bucket(bNews).Delete(key)
			}
			if r.Daily {
				return nil
			}
			for _, sym := range r.Symbols {
				sk := position(id, sym)
				if _, ok := e.states[sk]; ok {
					stats.RuleStates--
					if err := tx.Bucket(bRuleState).Delete([]byte(sk)); err != nil {
						return err
					}
				}
				w := e.watches[sym]
				for key := range r.Indicators {
					if !w.usedByOther(id, key) {
						if err := deleteCandles(tx, sym, key); err != nil {
							return err
						}
					}
				}
				if len(w.rules) == 1 {
					if err := tx.Bucket(bMarkets).Delete([]byte(sym)); err != nil {
						return err
					}
				} else if len(r.Indicators) > 0 {
					m, err := readMarket(tx, sym)
					if err != nil {
						return err
					}
					for name := range r.Indicators {
						if !w.usedByOther(id, name) {
							delete(m.Series, name)
							delete(m.Previous.Data, name)
						}
					}
					if err := putJSON(tx.Bucket(bMarkets), []byte(sym), m); err != nil {
						return err
					}
				}
			}
			return saveStats(tx, stats)
		})
		if err != nil {
			return err
		}
		e.userCount--
		if !r.Daily {
			e.positions -= len(r.Symbols)
			for _, sym := range r.Symbols {
				delete(e.states, position(id, sym))
				w := e.watches[sym]
				delete(w.rules, id)
				if len(w.rules) == 0 {
					delete(e.watches, sym)
					continue
				}
				for key := range r.Indicators {
					if !w.usedByOther(id, key) {
						delete(w.indicators, key)
					}
				}
			}
			e.notifySymbols()
		}
		e.publish(stats)
		return nil
	})
}

func (w *watch) usedByOther(id, key string) bool {
	for rid, r := range w.rules {
		if rid != id {
			if _, ok := r.Indicators[key]; ok {
				return true
			}
		}
	}
	return false
}

func readMarket(tx *bolt.Tx, sym string) (*market, error) {
	m := &market{Series: map[string]*rules.Series{}}
	if raw := tx.Bucket(bMarkets).Get([]byte(sym)); raw != nil {
		if err := json.Unmarshal(raw, m); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func detectionKey(user string, t time.Time) []byte {
	return userKey(user, t.UTC().Format("20060102150405.000000000"))
}

func (e *Engine) UserAlerts(ctx context.Context, user string, since time.Time) ([]rules.Alert, error) {
	result := []rules.Alert{}
	prefix := userKey(user, "")
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bUserAlerts).Cursor()
		for k, v := c.Seek(detectionKey(user, since)); bytes.HasPrefix(k, prefix); k, v = c.Next() {
			var a rules.Alert
			if err := json.Unmarshal(v, &a); err != nil {
				return err
			}
			result = append(result, a)
		}
		return nil
	})
	return result, err
}

func tickSymbols(tick domain.Tick) []string {
	names := []string{tick.Instrument}
	if tick.Source == "twelvedata" {
		if base, exchange, ok := strings.Cut(tick.Instrument, "@"); ok {
			names = append(names, base, base+":"+exchange)
		}
	}
	return names
}

// A market is decoded once per batch. A rollback discards all its candle changes.
func stagedMarket(tx *bolt.Tx, markets map[string]*market, sym string) (*market, error) {
	if m := markets[sym]; m != nil {
		return m, nil
	}
	m, err := readMarket(tx, sym)
	if err != nil {
		return nil, err
	}
	markets[sym] = m
	return m, nil
}

// evaluateUsers reports whether this event only corrected history. Such an
// event must not advance the quote, the operator rules or the stream clock.
func (e *Engine) evaluateUsers(tx *bolt.Tx, tick domain.Tick, olderMinute bool, markets map[string]*market, states map[string]ruleState, stats *Stats, remaining *int) (bool, error) {
	live := tick.Source == "twelvedata"
	minute := tick.Time.Truncate(time.Minute)
	corrected, current := false, false
	for _, sym := range tickSymbols(tick) {
		w := e.watches[sym]
		if w == nil {
			continue
		}
		m, err := stagedMarket(tx, markets, sym)
		if err != nil {
			return false, err
		}
		// A first WebSocket frame can belong to a candle already seeded
		// by REST, even before we have a price for this stream.
		if olderMinute || live && (minute.Before(m.LastMinute) || minute.Before(m.WarmUntil)) {
			found, err := correctMarket(tx, sym, w, m, tick)
			if err != nil {
				return false, err
			}
			corrected = corrected || found
			continue
		}
		current = true
		point := rules.Point{Price: tick.Price}
		if len(w.indicators) > 0 {
			point.Data = make(map[string]float64, len(w.indicators))
		}
		for key, ind := range w.indicators {
			s := m.Series[key]
			if s == nil {
				s = new(rules.Series)
				m.Series[key] = s
			}
			if live && s.ClosesAt(ind, tick.Time) {
				if err := saveClose(tx, sym, key, s, m.LastMinute); err != nil {
					return false, err
				}
			}
			s.Tick(ind, tick.Time, tick.Price)
			if s.Ready {
				point.Data[key] = s.Value
			}
		}
		for id, r := range w.rules {
			sk := position(id, sym)
			old, ok := states[sk]
			if !ok {
				old = e.states[sk]
			}
			var prev *rules.Point
			if old.Initialized {
				prev = &m.Previous
			}
			active := r.Condition.Match(point, prev)
			if old.Initialized && active == old.Predicate {
				continue
			}
			if !old.Initialized {
				stats.RuleStates++
				if stats.RuleStates > e.opts.MaxRuleStates {
					return false, ErrCapacity
				}
			}
			states[sk] = ruleState{Initialized: true, Predicate: active}
			if !active {
				continue
			}
			if *remaining <= 0 {
				return false, ErrAlertLimit
			}
			*remaining--
			detected := e.opts.Clock().UTC()
			a := rules.Alert{
				ID: stableAlertID(id+"\x00"+sym, identity(tick)), RuleID: id, Symbol: sym,
				TriggeredAt: tick.TriggerTime().Format(time.RFC3339Nano), DetectedAt: &detected,
				Values: r.Values(point),
			}
			if err := storeAlert(tx, r.User, a); err != nil {
				return false, err
			}
		}
		m.Previous = point
		if live {
			m.LastMinute = minute
			m.WarmUntil = time.Time{}
		}
	}
	return corrected && !current, nil
}

func storeAlert(tx *bolt.Tx, user string, a rules.Alert) error {
	b := tx.Bucket(bUserAlerts)
	seq, err := b.NextSequence()
	if err != nil {
		return err
	}
	return putJSON(b, append(detectionKey(user, *a.DetectedAt), uintKey(seq)...), a)
}
