package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/domain"
	bolt "go.etcd.io/bbolt"
)

type thresholdRule struct {
	threshold domain.Decimal
	id        string
}

type ruleIndex struct {
	revision     uint64
	sorted       bool
	all, percent []string
	thresholds   []thresholdRule
	maxWindow    time.Duration
}

func (x *ruleIndex) window() time.Duration {
	if x == nil {
		return 0
	}
	return x.maxWindow
}

func (e *Engine) indexRule(r domain.Rule) {
	x := e.indexes[r.Instrument]
	if x == nil {
		x = &ruleIndex{}
		e.indexes[r.Instrument] = x
	}
	x.revision = e.revision
	x.add(r)
}

func (x *ruleIndex) add(r domain.Rule) {
	x.all = append(x.all, r.ID)
	if r.WindowSeconds > 0 {
		x.percent = append(x.percent, r.ID)
		x.maxWindow = max(x.maxWindow, time.Duration(r.WindowSeconds)*time.Second)
	} else {
		x.thresholds = append(x.thresholds, thresholdRule{r.Threshold, r.ID})
	}
	x.sorted = false
}

// Build a replacement before committing a deletion or a set of one-shot alerts.
func (e *Engine) remainingRules(instrument string, remove func(string) bool) *ruleIndex {
	old := e.indexes[instrument]
	if old == nil {
		return nil
	}
	next := &ruleIndex{revision: old.revision}
	for _, id := range old.all {
		if !remove(id) {
			next.add(e.rules[id])
		}
	}
	if len(next.all) == 0 {
		return nil
	}
	return next
}

func (x *ruleIndex) candidates(s streamState, price domain.Decimal) []string {
	// Sort once after a group of edits, on the first tick for this instrument.
	if !x.sorted {
		sort.Strings(x.all)
		sort.Strings(x.percent)
		sort.Slice(x.thresholds, func(i, j int) bool {
			a, b := x.thresholds[i], x.thresholds[j]
			if a.threshold == b.threshold {
				return a.id < b.id
			}
			return a.threshold < b.threshold
		})
		x.sorted = true
	}
	if s.Time.IsZero() || s.Revision != x.revision {
		return x.all
	}
	if price == s.Price {
		return x.percent
	}
	lo, hi := min(price, s.Price), max(price, s.Price)
	from := sort.Search(len(x.thresholds), func(i int) bool { return x.thresholds[i].threshold >= lo })
	ids := slices.Clip(x.percent)
	for _, r := range x.thresholds[from:] {
		if r.threshold > hi {
			break
		}
		ids = append(ids, r.id)
	}
	return ids
}

func (e *Engine) PutRule(ctx context.Context, r domain.Rule) (domain.Rule, error) {
	if r.Mode == "" {
		r.Mode = domain.Once
	}
	if err := r.Validate(); err != nil {
		return domain.Rule{}, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	err := e.write(ctx, func() error {
		if existing, ok := e.rules[r.ID]; ok {
			r.CreatedAt = existing.CreatedAt
			if r != existing {
				return fmt.Errorf("%w: rule ID already has different configuration", ErrConflict)
			}
			return nil
		}
		if len(e.rules)+e.userCount >= e.opts.MaxRules {
			return ErrCapacity
		}
		r.CreatedAt = e.opts.Clock().UTC()
		stats := e.Stats()
		stats.Rules++
		err := e.db.Update(func(tx *bolt.Tx) error {
			if tx.Bucket(bTombstones).Get([]byte(r.ID)) != nil {
				return fmt.Errorf("%w: deleted rule IDs cannot be reused", ErrConflict)
			}
			if err := putJSON(tx.Bucket(bRules), []byte(r.ID), r); err != nil {
				return err
			}
			if err := tx.Bucket(bMeta).Put([]byte("revision"), uintKey(e.revision+1)); err != nil {
				return err
			}
			return saveStats(tx, stats)
		})
		if err != nil {
			return err
		}
		e.rules[r.ID] = r
		e.revision++
		e.indexRule(r)
		e.publish(stats)
		return nil
	})
	if err != nil {
		return domain.Rule{}, err
	}
	return r, nil
}

func (e *Engine) DeleteRule(ctx context.Context, id string) error {
	return e.write(ctx, func() error {
		r, exists := e.rules[id]
		if !exists {
			return e.db.View(func(tx *bolt.Tx) error {
				if tx.Bucket(bTombstones).Get([]byte(id)) != nil {
					return nil
				}
				return ErrNotFound
			})
		}
		stats := e.Stats()
		stats.Rules--
		var keys []string
		for key := range e.states {
			if strings.HasPrefix(key, id+"\x00") {
				keys = append(keys, key)
			}
		}
		stats.RuleStates -= len(keys)
		streams := make(map[string]streamState)
		next := e.remainingRules(r.Instrument, func(key string) bool { return key == id })
		e.trimWindows(r.Instrument, next, streams, &stats)
		err := e.db.Update(func(tx *bolt.Tx) error {
			if err := tx.Bucket(bRules).Delete([]byte(id)); err != nil {
				return err
			}
			if err := tx.Bucket(bRuleMeta).Delete([]byte(id)); err != nil {
				return err
			}
			if err := tx.Bucket(bTombstones).Put([]byte(id), []byte{1}); err != nil {
				return err
			}
			for _, key := range keys {
				if err := tx.Bucket(bRuleState).Delete([]byte(key)); err != nil {
					return err
				}
			}
			for key, stream := range streams {
				if err := putJSON(tx.Bucket(bStreams), []byte(key), stream); err != nil {
					return err
				}
			}
			return saveStats(tx, stats)
		})
		if err != nil {
			return err
		}
		delete(e.rules, id)
		delete(e.metas, id)
		for _, key := range keys {
			delete(e.states, key)
		}
		maps.Copy(e.streams, streams)
		e.replaceIndex(r.Instrument, next)
		e.publish(stats)
		return nil
	})
}

func (e *Engine) replaceIndex(instrument string, next *ruleIndex) {
	if next == nil {
		delete(e.indexes, instrument)
	} else {
		e.indexes[instrument] = next
	}
}

// RulesPage lists a bounded lexicographic page; the next cursor is the last ID.
func (e *Engine) RulesPage(ctx context.Context, afterID string, limit int) ([]domain.RuleView, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("%w: limit must be 1..1000", ErrValidation)
	}
	out := []domain.RuleView{}
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bRules).Cursor()
		k, v := c.First()
		if afterID != "" {
			k, v = c.Seek([]byte(afterID))
			if bytes.Equal(k, []byte(afterID)) {
				k, v = c.Next()
			}
		}
		for ; k != nil && len(out) < limit; k, v = c.Next() {
			var r domain.Rule
			var m ruleMeta
			if err := json.Unmarshal(v, &r); err != nil {
				return err
			}
			if b := tx.Bucket(bRuleMeta).Get(k); b != nil {
				if err := json.Unmarshal(b, &m); err != nil {
					return err
				}
			}
			view := domain.RuleView{Rule: r, FiredCount: m.FiredCount, Spent: m.Spent}
			if !m.LastFired.IsZero() {
				when := m.LastFired
				view.LastFiredAt = &when
			}
			out = append(out, view)
		}
		return nil
	})
	return out, err
}
