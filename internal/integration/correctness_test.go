// Package integration_test exercises public component boundaries, including
// durable retries across a process-equivalent close/reopen boundary.
package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/delivery"
	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
)

type referenceState struct {
	initialized, predicate bool
	lastFired              time.Time
}

type reference struct {
	rules  map[string]domain.Rule
	states map[string]referenceState
	spent  map[string]bool
	quotes map[string]domain.Tick
	high   map[string]uint64
	seen   map[string]bool
}

// This deliberately evaluates every active rule for every matching tick. It is
// independent of the engine's sorted threshold range and revision index.
func (m *reference) apply(ticks []domain.Tick) (events []string, accepted, duplicates, stale int) {
	for _, tick := range ticks {
		sk := tick.Source + "|" + tick.Instrument
		key := sk + "|" + tick.ID
		if m.seen[key] {
			duplicates++
			continue
		}
		m.seen[key] = true
		prior := m.quotes[sk]
		if tick.Time.Before(prior.Time) || tick.Sequence > 0 && m.high[sk] > 0 && tick.Sequence <= m.high[sk] {
			stale++
			continue
		}
		accepted++
		for id, rule := range m.rules {
			if rule.Instrument != tick.Instrument || m.spent[id] {
				continue
			}
			stateKey := id + "|" + tick.Source
			state := m.states[stateKey]
			var predicate, fire bool
			switch rule.Kind {
			case domain.Above:
				predicate = tick.Price > rule.Threshold
				fire = predicate && (!state.initialized || !state.predicate)
			case domain.Below:
				predicate = tick.Price < rule.Threshold
				fire = predicate && (!state.initialized || !state.predicate)
			case domain.CrossUp:
				predicate = tick.Price > rule.Threshold
				fire = state.initialized && prior.Price <= rule.Threshold && tick.Price > rule.Threshold
			case domain.CrossDown:
				predicate = tick.Price < rule.Threshold
				fire = state.initialized && prior.Price >= rule.Threshold && tick.Price < rule.Threshold
			}
			if !state.lastFired.IsZero() && tick.Time.Sub(state.lastFired) < time.Duration(rule.CooldownSeconds)*time.Second {
				fire = false
			}
			state.initialized, state.predicate = true, predicate
			if fire {
				events = append(events, fmt.Sprintf("%s|%s|%s|%s", id, tick.Source, tick.ID, tick.Price))
				state.lastFired = tick.Time
				if rule.Mode == domain.Once {
					m.spent[id] = true
				}
			}
			m.states[stateKey] = state
		}
		m.quotes[sk] = tick
		if tick.Sequence > m.high[sk] {
			m.high[sk] = tick.Sequence
		}
	}
	sort.Strings(events)
	return
}

func TestThresholdIndexMatchesNaiveSemanticsAcrossSourcesAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "index.db")
	opts := engine.Options{MaxBatchTicks: 256}
	e, err := engine.Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	model := reference{rules: map[string]domain.Rule{}, states: map[string]referenceState{}, spent: map[string]bool{}, quotes: map[string]domain.Tick{}, high: map[string]uint64{}, seen: map[string]bool{}}
	kinds := []string{domain.Above, domain.Below, domain.CrossUp, domain.CrossDown}
	for i := 0; i < 48; i++ {
		rule := domain.Rule{ID: fmt.Sprintf("rule-%02d", i), Name: "oracle threshold", Instrument: []string{"BTC/USD", "ETH/USD"}[i%2], Kind: kinds[(i/2)%4], Threshold: domain.Decimal(int64(98+(i/8)%5) * domain.Scale), Mode: domain.Edge, CooldownSeconds: int64((i / 4) % 3)}
		if i%7 == 0 {
			rule.Mode = domain.Once
		}
		if _, err := e.PutRule(ctx, rule); err != nil {
			t.Fatal(err)
		}
		model.rules[rule.ID] = rule
	}
	rng := rand.New(rand.NewSource(12))
	base := time.Date(2026, 12, 12, 8, 12, 0, 0, time.UTC)
	sequences := map[string]uint64{}
	var ticks []domain.Tick
	for i := 0; i < 480; i++ {
		source := []string{"venue-a", "venue-b"}[rng.Intn(2)]
		instrument := []string{"BTC/USD", "ETH/USD"}[rng.Intn(2)]
		sk := source + instrument
		sequences[sk]++
		tick := domain.Tick{ID: fmt.Sprintf("tick-%04d", i), Source: source, Instrument: instrument, Time: base.Add(time.Duration(i/4) * time.Second), Price: domain.Decimal(int64(97+rng.Intn(8)) * domain.Scale), Sequence: sequences[sk]}
		if i%11 == 0 {
			tick.Sequence = 0
		}
		if i > 20 && i%29 == 0 {
			tick.Time = base // A late event is recorded as stale, not evaluated.
		}
		ticks = append(ticks, tick)
		if i%31 == 0 {
			ticks = append(ticks, tick)
		}
	}
	var cursor uint64
	for offset := 0; offset < len(ticks); offset += 41 {
		if offset == 246 {
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			e, err = engine.Open(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			if e.Stats().LastCursor != cursor {
				t.Fatalf("cursor changed across reopen: got %d want %d", e.Stats().LastCursor, cursor)
			}
			if err := e.DeleteRule(ctx, "rule-03"); err != nil {
				t.Fatal(err)
			}
			delete(model.rules, "rule-03")
			late := domain.Rule{ID: "late-cross", Name: "added after established streams", Instrument: "BTC/USD", Kind: domain.CrossUp, Threshold: domain.Decimal(100 * domain.Scale), Mode: domain.Edge, CooldownSeconds: 2}
			if _, err := e.PutRule(ctx, late); err != nil {
				t.Fatal(err)
			}
			model.rules[late.ID] = late
		}
		end := min(offset+41, len(ticks))
		batch := ticks[offset:end]
		want, accepted, duplicates, stale := model.apply(batch)
		result, err := e.Submit(ctx, batch)
		if err != nil {
			t.Fatal(err)
		}
		if result.Accepted != accepted || result.Duplicates != duplicates || result.Stale != stale || result.Alerts != len(want) {
			t.Fatalf("offset %d counters got %+v; want accepted=%d duplicate=%d stale=%d alerts=%d", offset, result, accepted, duplicates, stale, len(want))
		}
		alerts, err := e.Alerts(ctx, cursor, 1000)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range alerts {
			if a.Cursor != cursor+1 {
				t.Fatalf("cursor is not contiguous: got %d after %d", a.Cursor, cursor)
			}
			cursor = a.Cursor
			got = append(got, fmt.Sprintf("%s|%s|%s|%s", a.RuleID, a.Source, a.TickID, a.Price))
		}
		sort.Strings(got)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("offset %d indexed alerts differ from naive oracle:\ngot %v\nwant %v", offset, got, want)
		}
	}
}

type notifyingStore struct {
	engine *engine.Engine
	marks  chan domain.DeliveryUpdate
}

func (s notifyingStore) Pending(ctx context.Context, limit int) ([]domain.OutboxItem, error) {
	return s.engine.Pending(ctx, limit)
}

func (s notifyingStore) MarkDelivery(ctx context.Context, id string, u domain.DeliveryUpdate) error {
	if err := s.engine.MarkDelivery(ctx, id, u); err != nil {
		return err
	}
	s.marks <- u
	return nil
}

func runWorkerUntilMark(t *testing.T, w *delivery.Worker, marks <-chan domain.DeliveryUpdate) domain.DeliveryUpdate {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var update domain.DeliveryUpdate
	select {
	case update = <-marks:
	case err := <-done:
		t.Fatalf("worker exited before persisted update: %v", err)
	case <-ctx.Done():
		t.Fatal("no persisted delivery update")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("worker cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker failed to stop")
	}
	return update
}

func TestWebhookRetryStateAndStableIdentitySurviveDatabaseReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "outbox.db")
	e, err := engine.Open(path, engine.Options{EnableOutbox: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	rule := domain.Rule{ID: "durable-once", Name: "persisted once alert", Instrument: "BTC/USD", Kind: domain.Above, Threshold: domain.Decimal(100 * domain.Scale), Mode: domain.Once}
	if _, err := e.PutRule(ctx, rule); err != nil {
		t.Fatal(err)
	}
	tick := domain.Tick{ID: "same-stable-market-event", Source: "test", Instrument: "BTC/USD", Price: domain.Decimal(101 * domain.Scale), Time: time.Now().UTC()}
	if result, err := e.Submit(ctx, []domain.Tick{tick}); err != nil || result.Alerts != 1 {
		t.Fatalf("create durable alert: %+v %v", result, err)
	}
	var calls atomic.Int64
	var mu sync.Mutex
	var bodies, ids []string
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		ids = append(ids, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	cfg := delivery.Config{URL: sink.URL, Secret: "integration-test-signing-secret", AllowPrivate: true, BaseBackoff: time.Hour, MaxBackoff: time.Hour, PollInterval: time.Millisecond, Timeout: time.Second, MaxAttempts: 3}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	firstStore := notifyingStore{engine: e, marks: make(chan domain.DeliveryUpdate, 4)}
	first, err := delivery.New(cfg, firstStore, logger)
	if err != nil {
		t.Fatal(err)
	}
	failed := runWorkerUntilMark(t, first, firstStore.marks)
	if failed.Attempts != 1 || failed.Delivered || failed.Dead || failed.NextAttemptAt.IsZero() {
		t.Fatalf("unexpected persisted retry: %+v", failed)
	}
	if e.Stats().PendingDeliveries != 1 || e.Stats().DeliveredAlerts != 0 {
		t.Fatalf("intent disappeared after retry: %+v", e.Stats())
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	// Move only the engine's injected due-item clock forward. No real sleep or
	// shortened timing assumptions are needed to exercise a persisted retry.
	e, err = engine.Open(path, engine.Options{EnableOutbox: true, Clock: func() time.Time { return failed.NextAttemptAt.Add(time.Second) }})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := e.Pending(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].Attempts != 1 {
		t.Fatalf("retry state did not survive reopen: %+v %v", pending, err)
	}
	if result, err := e.Submit(ctx, []domain.Tick{tick}); err != nil || result.Duplicates != 1 || result.Alerts != 0 {
		t.Fatalf("market replay created another alert: %+v %v", result, err)
	}
	secondStore := notifyingStore{engine: e, marks: make(chan domain.DeliveryUpdate, 4)}
	second, err := delivery.New(cfg, secondStore, logger)
	if err != nil {
		t.Fatal(err)
	}
	delivered := runWorkerUntilMark(t, second, secondStore.marks)
	if !delivered.Delivered || delivered.Attempts != 2 || delivered.Dead {
		t.Fatalf("reopened delivery did not continue attempt count: %+v", delivered)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] || bodies[0] != bodies[1] {
		t.Fatalf("durable retry changed identity/body: ids=%v bodies=%v", ids, bodies)
	}
	alerts, err := e.Alerts(ctx, 0, 10)
	if err != nil || len(alerts) != 1 || alerts[0].Cursor != 1 || e.Stats().PendingDeliveries != 0 || e.Stats().DeliveredAlerts != 1 {
		t.Fatalf("durable journal/outbox mismatch: alerts=%+v err=%v stats=%+v", alerts, err, e.Stats())
	}
}
