// Package engine evaluates price alerts with one writer per bbolt database.
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/adonese/pulse/internal/domain"
	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
)

var (
	ErrValidation     = errors.New("validation failed")
	ErrBatchSize      = fmt.Errorf("%w: invalid batch size", ErrValidation)
	ErrConflict       = errors.New("identity conflict")
	ErrCapacity       = errors.New("configured capacity exceeded")
	ErrAlertLimit     = fmt.Errorf("%w: too many alerts in one batch", ErrCapacity)
	ErrClosed         = errors.New("engine is closed")
	ErrNotFound       = errors.New("not found")
	ErrOutcomeUnknown = errors.New("commit outcome unknown, retry with the same IDs")
)

var (
	bMeta         = []byte("meta")
	bRules        = []byte("rules")
	bTombstones   = []byte("rule_tombstones")
	bRuleMeta     = []byte("rule_meta")
	bRuleState    = []byte("rule_state")
	bStreams      = []byte("streams")
	bQuotes       = []byte("quotes")
	bIdentities   = []byte("tick_identities")
	bAlerts       = []byte("alerts")
	bOutbox       = []byte("outbox")
	bOutboxCursor = []byte("outbox_cursor")
	bDue          = []byte("outbox_due")
	buckets       = [][]byte{bMeta, bRules, bTombstones, bRuleMeta, bRuleState, bStreams, bQuotes, bIdentities, bAlerts, bOutbox, bOutboxCursor, bDue, bUserRules, bUserAlerts, bMarkets, bCandles, bNews, bSeenNews}
)

type Options struct {
	QueueSize         int
	MaxBatchTicks     int
	MaxAlertsPerBatch int
	MaxRules          int
	MaxInstruments    int // Maximum source+instrument streams.
	MaxHistoryPoints  int // Total samples across all streams.
	MaxRuleStates     int // Distinct (rule, source) pairs.
	EnableOutbox      bool
	Clock             func() time.Time
}

func (o Options) WithDefaults() Options {
	if o.QueueSize <= 0 {
		o.QueueSize = 128
	}
	if o.MaxBatchTicks <= 0 {
		o.MaxBatchTicks = 256
	}
	if o.MaxAlertsPerBatch <= 0 {
		o.MaxAlertsPerBatch = 50_000
	}
	if o.MaxRules <= 0 {
		o.MaxRules = 20_000
	}
	if o.MaxInstruments <= 0 {
		o.MaxInstruments = 1024
	}
	if o.MaxHistoryPoints <= 0 {
		o.MaxHistoryPoints = 200_000
	}
	if o.MaxRuleStates <= 0 {
		o.MaxRuleStates = 200_000
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	return o
}

type Stats struct {
	ReceivedTicks              uint64  `json:"received_ticks"`
	AcceptedTicks              uint64  `json:"accepted_ticks"`
	DuplicateTicks             uint64  `json:"duplicate_ticks"`
	StaleTicks                 uint64  `json:"stale_ticks"`
	AlertsCreated              uint64  `json:"alerts_created"`
	BatchesCommitted           uint64  `json:"batches_committed"`
	RejectedBatches            uint64  `json:"rejected_batches"`
	QueueDepth                 int     `json:"queue_depth"`
	QueueCapacity              int     `json:"queue_capacity"`
	Rules                      int     `json:"rules"`
	Instruments                int     `json:"instruments"`
	HistoryPoints              int     `json:"history_points"`
	RuleStates                 int     `json:"rule_states"`
	LastCursor                 uint64  `json:"last_cursor"`
	PendingDeliveries          uint64  `json:"pending_deliveries"`
	DeadDeliveries             uint64  `json:"dead_deliveries"`
	DeliveredAlerts            uint64  `json:"delivered_alerts"`
	CommitDurationSecondsTotal float64 `json:"commit_duration_seconds_total"`
	CommitDurationSecondsMax   float64 `json:"commit_duration_seconds_max"`
}

type sample struct {
	Time  time.Time      `json:"time"`
	Price domain.Decimal `json:"price"`
}

type streamState struct {
	domain.Quote
	HighSequence uint64   `json:"high_sequence,omitempty"`
	Revision     uint64   `json:"revision"`
	History      []sample `json:"history,omitempty"`
}

type ruleMeta struct {
	FiredCount uint64    `json:"fired_count"`
	Spent      bool      `json:"spent"`
	LastFired  time.Time `json:"last_fired"`
}

type ruleState struct {
	Initialized bool      `json:"initialized"`
	Predicate   bool      `json:"predicate"`
	LastFired   time.Time `json:"last_fired"`
}

type Engine struct {
	db                   *bolt.DB
	opts                 Options
	queue                chan func()
	done                 chan struct{}
	admission            sync.RWMutex
	closing              bool
	closeOnce            sync.Once
	closeErr             error
	statsMu              sync.RWMutex
	stats                Stats
	rules                map[string]domain.Rule
	metas                map[string]ruleMeta
	states               map[string]ruleState
	streams              map[string]streamState
	indexes              map[string]*ruleIndex
	revision             uint64
	watches              map[string]*watch
	changes              chan struct{}
	positions, userCount int

	beforeCommit func() error // Test hook for forcing a rollback.
}

func Open(path string, opts Options) (*Engine, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: database path is empty", ErrValidation)
	}
	opts = opts.WithDefaults()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("open durable engine: %w", err)
	}
	e := &Engine{
		db: db, opts: opts, queue: make(chan func(), opts.QueueSize), done: make(chan struct{}),
		rules: make(map[string]domain.Rule), metas: make(map[string]ruleMeta),
		states: make(map[string]ruleState), streams: make(map[string]streamState),
		indexes: make(map[string]*ruleIndex),
		watches: make(map[string]*watch), changes: make(chan struct{}, 1),
	}
	if err := db.Update(e.load); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("load engine: %w", err)
	}
	go func() {
		defer close(e.done)
		for write := range e.queue {
			write()
		}
	}()
	return e, nil
}

func loadBucket[T any](b *bolt.Bucket, dst map[string]T) error {
	return b.ForEach(func(k, data []byte) error {
		var v T
		if err := json.Unmarshal(data, &v); err != nil {
			return err
		}
		dst[string(k)] = v
		return nil
	})
}

func (e *Engine) load(tx *bolt.Tx) error {
	// Older databases may predate the two read indexes. Only build missing ones.
	needQuotes := tx.Bucket(bQuotes) == nil
	needCursors := tx.Bucket(bOutboxCursor) == nil
	for _, name := range buckets {
		if _, err := tx.CreateBucketIfNotExists(name); err != nil {
			return err
		}
	}
	meta := tx.Bucket(bMeta)
	if schema := meta.Get([]byte("schema")); schema == nil {
		if err := meta.Put([]byte("schema"), []byte("1")); err != nil {
			return err
		}
	} else if string(schema) != "1" {
		return errors.New("unsupported database schema version")
	}
	if data := meta.Get([]byte("stats")); data != nil {
		if err := json.Unmarshal(data, &e.stats); err != nil {
			return err
		}
	}
	if data := meta.Get([]byte("revision")); data != nil {
		e.revision = binary.BigEndian.Uint64(data)
	}
	if err := loadBucket(tx.Bucket(bRules), e.rules); err != nil {
		return err
	}
	if err := loadBucket(tx.Bucket(bRuleMeta), e.metas); err != nil {
		return err
	}
	if err := loadBucket(tx.Bucket(bRuleState), e.states); err != nil {
		return err
	}
	if err := loadBucket(tx.Bucket(bStreams), e.streams); err != nil {
		return err
	}
	for id, rule := range e.rules {
		if !e.metas[id].Spent {
			e.indexRule(rule)
		}
	}
	if err := e.loadUsers(tx); err != nil {
		return err
	}
	e.stats.Rules = len(e.rules)
	e.stats.Instruments = len(e.streams)
	e.stats.RuleStates = len(e.states)
	e.stats.HistoryPoints = 0
	e.stats.resetProcessMetrics()
	for key, stream := range e.streams {
		// Reclaim stale windows left by earlier versions before enforcing limits.
		window := e.indexes[stream.Instrument].window()
		if stream.trim(window) {
			e.streams[key] = stream
			if err := putJSON(tx.Bucket(bStreams), []byte(key), stream); err != nil {
				return err
			}
		}
		e.stats.HistoryPoints += len(stream.History)
		if needQuotes {
			if err := putJSON(tx.Bucket(bQuotes), []byte(key), stream.Quote); err != nil {
				return err
			}
		}
	}
	if len(e.rules)+e.userCount > e.opts.MaxRules || e.positions > e.opts.MaxRuleStates || len(e.streams) > e.opts.MaxInstruments ||
		len(e.states) > e.opts.MaxRuleStates || e.stats.HistoryPoints > e.opts.MaxHistoryPoints {
		return fmt.Errorf("%w: stored rules, streams, states or history exceed configured limits", ErrCapacity)
	}
	if needCursors {
		return tx.Bucket(bOutbox).ForEach(func(id, data []byte) error {
			var item domain.OutboxItem
			if err := json.Unmarshal(data, &item); err != nil {
				return err
			}
			return tx.Bucket(bOutboxCursor).Put(uintKey(item.Alert.Cursor), id)
		})
	}
	return nil
}

// Once queued, a write finishes even if its caller stops waiting. Only use
// values returned by the closure after write reports success.
func (e *Engine) write(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	result := make(chan error, 1)
	e.admission.RLock()
	if e.closing {
		e.admission.RUnlock()
		return ErrClosed
	}
	select {
	case e.queue <- func() { result <- fn() }:
		e.admission.RUnlock()
	case <-ctx.Done():
		e.admission.RUnlock()
		return ctx.Err()
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		select {
		case err := <-result:
			return err
		default:
			return fmt.Errorf("%w: %v", ErrOutcomeUnknown, ctx.Err())
		}
	}
}

func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.admission.Lock()
		e.closing = true
		close(e.queue)
		e.admission.Unlock()
		<-e.done
		e.closeErr = e.db.Close()
	})
	return e.closeErr
}

func (e *Engine) view(ctx context.Context, fn func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := e.db.View(fn)
	if errors.Is(err, berrors.ErrDatabaseNotOpen) {
		return ErrClosed
	}
	return err
}

func (e *Engine) Ping(ctx context.Context) error {
	return e.view(ctx, func(*bolt.Tx) error { return nil })
}

func (e *Engine) Stats() Stats {
	e.statsMu.RLock()
	s := e.stats
	e.statsMu.RUnlock()
	s.QueueDepth = len(e.queue)
	s.QueueCapacity = cap(e.queue)
	return s
}

func (e *Engine) publish(s Stats) {
	e.statsMu.Lock()
	e.stats = s
	e.statsMu.Unlock()
}

// Rejections and timings describe this process. A failed transaction cannot
// persist its own rejection count or final commit duration.
func (s *Stats) resetProcessMetrics() {
	s.RejectedBatches = 0
	s.CommitDurationSecondsTotal = 0
	s.CommitDurationSecondsMax = 0
	s.QueueDepth, s.QueueCapacity = 0, 0
}

func saveStats(tx *bolt.Tx, s Stats) error {
	s.resetProcessMetrics()
	return putJSON(tx.Bucket(bMeta), []byte("stats"), s)
}

func putJSON(b *bolt.Bucket, k []byte, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.Put(k, data)
}

func uintKey(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return b
}

func streamKey(source, instrument string) string { return source + "\x00" + instrument }
func stateKey(rule, source string) string        { return rule + "\x00" + source }
func identity(t domain.Tick) [32]byte {
	return sha256.Sum256([]byte(t.Source + "\x00" + t.Instrument + "\x00" + t.ID))
}

func fingerprint(t domain.Tick) [32]byte {
	t.Time = t.Time.UTC()
	b, _ := json.Marshal(t)
	return sha256.Sum256(b)
}

func (e *Engine) Snapshot(ctx context.Context) ([]domain.Quote, error) {
	out := []domain.Quote{}
	err := e.view(ctx, func(tx *bolt.Tx) error {
		return tx.Bucket(bQuotes).ForEach(func(_, v []byte) error {
			var s domain.Quote
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			out = append(out, s)
			return nil
		})
	})
	return out, err
}

func (e *Engine) Alerts(ctx context.Context, after uint64, limit int) ([]domain.Alert, error) {
	if limit <= 0 || limit > 1000 {
		return nil, fmt.Errorf("%w: limit must be 1..1000", ErrValidation)
	}
	out := []domain.Alert{}
	if after == math.MaxUint64 {
		return out, nil
	}
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bAlerts).Cursor()
		for k, v := c.Seek(uintKey(after + 1)); k != nil && len(out) < limit; k, v = c.Next() {
			var a domain.Alert
			if err := json.Unmarshal(v, &a); err != nil {
				return err
			}
			out = append(out, a)
		}
		return nil
	})
	return out, err
}

func stableAlertID(ruleID string, key [32]byte) string {
	h := sha256.New()
	h.Write([]byte(ruleID))
	h.Write([]byte{0})
	h.Write(key[:])
	return hex.EncodeToString(h.Sum(nil))
}
