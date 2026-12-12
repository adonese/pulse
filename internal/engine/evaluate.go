package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/rules"
	bolt "go.etcd.io/bbolt"
)

func (e *Engine) Submit(ctx context.Context, ticks []domain.Tick) (domain.BatchResult, error) {
	return e.submit(ctx, ticks, false)
}

func (e *Engine) SubmitEval(ctx context.Context, ticks []domain.Tick) (domain.BatchResult, error) {
	return e.submit(ctx, ticks, true)
}

func (e *Engine) submit(ctx context.Context, ticks []domain.Tick, eval bool) (domain.BatchResult, error) {
	if len(ticks) == 0 || (!eval && len(ticks) > e.opts.MaxBatchTicks) {
		return domain.BatchResult{}, fmt.Errorf("%w: ticks must contain 1..%d entries", ErrBatchSize, e.opts.MaxBatchTicks)
	}
	copyTicks := slices.Clone(ticks)
	prefix := ""
	if eval {
		prefix = rand.Text()
	}
	for i := range copyTicks {
		if rules.IsEval(copyTicks[i].Instrument) != eval || copyTicks[i].Instrument == "EVAL:" {
			return domain.BatchResult{}, fmt.Errorf("%w: ticks[%d]: EVAL: symbols are required and reserved for /eval/ticks", ErrValidation, i)
		}
		if eval {
			copyTicks[i].ID = prefix + "-" + strconv.Itoa(i)
			copyTicks[i].Source = "eval"
			copyTicks[i].Sequence = 0
		}
		copyTicks[i].Time = copyTicks[i].Time.UTC()
		if err := copyTicks[i].Validate(); err != nil {
			return domain.BatchResult{}, fmt.Errorf("%w: ticks[%d]: %v", ErrValidation, i, err)
		}
	}
	var result domain.BatchResult
	err := e.write(ctx, func() error {
		var err error
		result, err = e.process(copyTicks, eval)
		return err
	})
	if err != nil {
		return domain.BatchResult{}, err
	}
	return result, nil
}

func (e *Engine) process(ticks []domain.Tick, eval bool) (domain.BatchResult, error) {
	start := time.Now()
	result := domain.BatchResult{Results: make([]domain.TickResult, 0, len(ticks))}
	streams := map[string]streamState{}
	states := map[string]ruleState{}
	metas := map[string]ruleMeta{}
	stats := e.Stats()
	stats.ReceivedTicks += uint64(len(ticks))
	now := e.opts.Clock().UTC()
	spent := make(map[string]*ruleIndex)
	markets := make(map[string]*market)
	remaining := e.opts.MaxAlertsPerBatch
	err := e.db.Update(func(tx *bolt.Tx) error {
		for i, tick := range ticks {
			key := identity(tick)
			finger := fingerprint(tick)
			if previous := tx.Bucket(bIdentities).Get(key[:]); previous != nil {
				if len(previous) != 33 || !bytes.Equal(previous[:32], finger[:]) {
					return fmt.Errorf("%w: tick %q was already used with a different payload", ErrConflict, tick.ID)
				}
				result.Duplicates++
				r := domain.TickResult{ID: tick.ID, Status: "duplicate"}
				if previous[32] == 1 {
					r.Reason = "originally_stale"
				}
				result.Results = append(result.Results, r)
				continue
			}
			sk := streamKey(tick.Source, tick.Instrument)
			stream, staged := streams[sk]
			if !staged {
				stream = e.streams[sk]
			}
			staleReason := stream.staleReason(tick)
			if eval && staleReason != "" {
				return fmt.Errorf("%w: ticks[%d]: %s timestamp %s precedes %s", ErrValidation, i, tick.Instrument, tick.Time.Format(time.RFC3339Nano), stream.Time.Format(time.RFC3339Nano))
			}
			corrected := false
			olderMinute := tick.Source == "twelvedata" && staleReason == "older_event_time" &&
				tick.Time.Truncate(time.Minute).Before(stream.Time.Truncate(time.Minute))
			if staleReason == "" || olderMinute {
				var err error
				corrected, err = e.evaluateUsers(tx, tick, olderMinute, markets, states, &stats, &remaining)
				if err != nil {
					return err
				}
			}
			identityValue := append(finger[:], 0)
			if staleReason != "" && !corrected {
				identityValue[32] = 1
			}
			if err := tx.Bucket(bIdentities).Put(key[:], identityValue); err != nil {
				return err
			}
			if corrected {
				result.Accepted++
				result.Results = append(result.Results, domain.TickResult{ID: tick.ID, Status: "accepted", Reason: "candle_correction"})
				continue
			}
			if staleReason != "" {
				result.Stale++
				result.Results = append(result.Results, domain.TickResult{ID: tick.ID, Status: "stale", Reason: staleReason})
				continue
			}
			if !staged {
				if stream.Time.IsZero() {
					stats.Instruments++
					if stats.Instruments > e.opts.MaxInstruments {
						return fmt.Errorf("%w: source+instrument streams", ErrCapacity)
					}
				}
				stream.History = slices.Clone(stream.History)
			}
			x := e.indexes[tick.Instrument]
			var candidates []string
			if x != nil {
				candidates = x.candidates(stream, tick.Price)
				stream.Revision = x.revision
			}
			for _, id := range candidates {
				r := e.rules[id]
				meta, ok := metas[id]
				if !ok {
					meta = e.metas[id]
				}
				if meta.Spent {
					continue
				}
				rsk := stateKey(id, tick.Source)
				previous, stagedState := states[rsk]
				if !stagedState {
					previous = e.states[rsk]
				}
				next, fire := previous.advance(r, tick, stream)
				if fire {
					if remaining <= 0 {
						return fmt.Errorf("%w (limit %d)", ErrAlertLimit, e.opts.MaxAlertsPerBatch)
					}
					if stats.LastCursor == math.MaxUint64 {
						return fmt.Errorf("%w: alert cursor exhausted", ErrCapacity)
					}
					remaining--
					stats.LastCursor++
					stats.AlertsCreated++
					result.Alerts++
					alert := domain.Alert{
						Cursor: stats.LastCursor, ID: stableAlertID(id, key), RuleID: id,
						Instrument: tick.Instrument, Kind: r.Kind, Price: tick.Price,
						Time: tick.Time, CreatedAt: now, TickID: tick.ID,
						Source: tick.Source, Reason: reason(r),
					}
					if err := putJSON(tx.Bucket(bAlerts), uintKey(alert.Cursor), alert); err != nil {
						return err
					}
					if e.opts.EnableOutbox {
						if err := enqueue(tx, alert); err != nil {
							return err
						}
						stats.PendingDeliveries++
					}
					meta.FiredCount++
					meta.LastFired = tick.Time
					if r.Mode == domain.Once {
						meta.Spent = true
						spent[r.Instrument] = nil
					}
					metas[id] = meta
				}
				if next != previous {
					if !stagedState && !previous.Initialized {
						stats.RuleStates++
						if stats.RuleStates > e.opts.MaxRuleStates {
							return fmt.Errorf("%w: per-rule source states", ErrCapacity)
						}
					}
					states[rsk] = next
				}
			}
			stream.Quote = domain.Quote{
				Source: tick.Source, Instrument: tick.Instrument, Price: tick.Price,
				Time: tick.Time, Sequence: tick.Sequence,
			}
			stream.HighSequence = max(stream.HighSequence, tick.Sequence)
			oldPoints := len(stream.History)
			stream.History = advanceHistory(stream.History, sample{tick.Time, tick.Price}, x.window())
			stats.HistoryPoints += len(stream.History) - oldPoints
			streams[sk] = stream
			result.Accepted++
			result.Results = append(result.Results, domain.TickResult{ID: tick.ID, Status: "accepted"})
		}
		for instrument := range spent {
			next := e.remainingRules(instrument, func(id string) bool { return metas[id].Spent })
			spent[instrument] = next
			e.trimWindows(instrument, next, streams, &stats)
		}
		if stats.HistoryPoints > e.opts.MaxHistoryPoints {
			return fmt.Errorf("%w: history needs %d points, limit is %d", ErrCapacity, stats.HistoryPoints, e.opts.MaxHistoryPoints)
		}
		for name, m := range markets {
			if err := putJSON(tx.Bucket(bMarkets), []byte(name), m); err != nil {
				return err
			}
		}
		for k, v := range streams {
			if err := putJSON(tx.Bucket(bStreams), []byte(k), v); err != nil {
				return err
			}
			if err := putJSON(tx.Bucket(bQuotes), []byte(k), v.Quote); err != nil {
				return err
			}
		}
		for k, v := range states {
			if err := putJSON(tx.Bucket(bRuleState), []byte(k), v); err != nil {
				return err
			}
		}
		for k, v := range metas {
			if err := putJSON(tx.Bucket(bRuleMeta), []byte(k), v); err != nil {
				return err
			}
		}
		stats.AcceptedTicks += uint64(result.Accepted)
		stats.DuplicateTicks += uint64(result.Duplicates)
		stats.StaleTicks += uint64(result.Stale)
		stats.BatchesCommitted++
		if err := saveStats(tx, stats); err != nil {
			return err
		}
		if e.beforeCommit != nil {
			return e.beforeCommit()
		}
		return nil
	})
	if err != nil {
		s := e.Stats()
		s.RejectedBatches++
		e.publish(s)
		return domain.BatchResult{}, err
	}
	maps.Copy(e.streams, streams)
	maps.Copy(e.states, states)
	maps.Copy(e.metas, metas)
	for instrument, next := range spent {
		e.replaceIndex(instrument, next)
	}
	duration := time.Since(start).Seconds()
	stats.CommitDurationSecondsTotal += duration
	stats.CommitDurationSecondsMax = max(stats.CommitDurationSecondsMax, duration)
	e.publish(stats)
	result.LastCursor = stats.LastCursor
	return result, nil
}

func (s streamState) staleReason(t domain.Tick) string {
	if t.Sequence > 0 && t.Sequence <= s.HighSequence {
		return "non_increasing_sequence"
	}
	if t.Time.Before(s.Time) {
		return "older_event_time"
	}
	return ""
}

// A suppressed entry still changes the predicate. Cooldown expiry alone
// cannot trigger an alert while the price remains in range.
func (prev ruleState) advance(r domain.Rule, tick domain.Tick, stream streamState) (ruleState, bool) {
	next := prev
	next.Initialized = true
	next.Predicate = condition(r, tick, stream)
	if !next.Predicate || prev.Predicate {
		return next, false
	}
	if !prev.Initialized && (r.Kind == domain.CrossUp || r.Kind == domain.CrossDown) {
		return next, false
	}
	if tick.Time.Sub(prev.LastFired) < time.Duration(r.CooldownSeconds)*time.Second {
		return next, false
	}
	next.LastFired = tick.Time
	return next, true
}

func advanceHistory(history []sample, current sample, window time.Duration) []sample {
	if window <= 0 {
		return []sample{current}
	}
	if n := len(history); n > 0 && history[n-1].Time.Equal(current.Time) {
		history[n-1] = current
	} else {
		history = append(history, current)
	}
	return prune(history, current.Time, window)
}

func prune(history []sample, now time.Time, window time.Duration) []sample {
	cutoff := now.Add(-window)
	i := sort.Search(len(history), func(i int) bool { return history[i].Time.After(cutoff) })
	// Keep the last sample at or before the cutoff as the baseline.
	return history[max(i-1, 0):]
}

func (s *streamState) trim(window time.Duration) bool {
	kept := prune(s.History, s.Time, window)
	if len(kept) == len(s.History) {
		return false
	}
	s.History = slices.Clone(kept)
	return true
}

// A one-shot rule is spent across all sources, including streams that were idle
// in this batch. Stage their shorter histories in the same transaction.
func (e *Engine) trimWindows(instrument string, next *ruleIndex, staged map[string]streamState, stats *Stats) {
	if next.window() >= e.indexes[instrument].window() {
		return
	}
	trim := func(key string, s streamState) {
		old := len(s.History)
		if s.Instrument == instrument && s.trim(next.window()) {
			staged[key] = s
			stats.HistoryPoints -= old - len(s.History)
		}
	}
	for key, s := range staged {
		trim(key, s)
	}
	for key, s := range e.streams {
		if _, ok := staged[key]; !ok {
			trim(key, s)
		}
	}
}

func condition(r domain.Rule, tick domain.Tick, stream streamState) bool {
	switch r.Kind {
	case domain.Above, domain.CrossUp:
		return tick.Price > r.Threshold
	case domain.Below, domain.CrossDown:
		return tick.Price < r.Threshold
	case domain.PercentUp, domain.PercentDown:
		cutoff := tick.Time.Add(-time.Duration(r.WindowSeconds) * time.Second)
		i := sort.Search(len(stream.History), func(i int) bool { return stream.History[i].Time.After(cutoff) }) - 1
		if i < 0 {
			return false
		}
		base := stream.History[i].Price
		// Big integers avoid overflow at high prices or large basis-point thresholds.
		delta := new(big.Int).Sub(big.NewInt(int64(tick.Price)), big.NewInt(int64(base)))
		if r.Kind == domain.PercentDown {
			delta.Neg(delta)
		}
		left := delta.Mul(delta, big.NewInt(10_000))
		right := new(big.Int).Mul(big.NewInt(int64(base)), big.NewInt(r.ChangeBPS))
		return left.Cmp(right) >= 0
	}
	return false
}

func reason(r domain.Rule) string {
	switch r.Kind {
	case domain.Above:
		return "price is strictly above " + r.Threshold.String()
	case domain.Below:
		return "price is strictly below " + r.Threshold.String()
	case domain.CrossUp:
		return "price crossed strictly above " + r.Threshold.String()
	case domain.CrossDown:
		return "price crossed strictly below " + r.Threshold.String()
	case domain.PercentUp:
		return fmt.Sprintf("price rose by at least %d basis points over %d seconds", r.ChangeBPS, r.WindowSeconds)
	case domain.PercentDown:
		return fmt.Sprintf("price fell by at least %d basis points over %d seconds", r.ChangeBPS, r.WindowSeconds)
	}
	return ""
}
