package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

var baseTime = time.Date(2026, 12, 12, 8, 12, 0, 0, time.UTC)

func decimal(s string) domain.Decimal {
	v, err := domain.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return v
}

func testTick(id, price string, seconds int) domain.Tick {
	return domain.Tick{ID: id, Source: "test", Instrument: "BTC/USD", Price: decimal(price), Time: baseTime.Add(time.Duration(seconds) * time.Second)}
}

func openTest(t *testing.T, options Options) *Engine {
	t.Helper()
	e, err := Open(filepath.Join(t.TempDir(), "engine.db"), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}

func put(t *testing.T, e *Engine, r domain.Rule) {
	t.Helper()
	if r.Name == "" {
		r.Name = r.ID
	}
	if r.Instrument == "" {
		r.Instrument = "BTC/USD"
	}
	if r.Mode == "" {
		r.Mode = domain.Edge
	}
	if _, err := e.PutRule(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func submit(t *testing.T, e *Engine, ticks ...domain.Tick) domain.BatchResult {
	t.Helper()
	v, err := e.Submit(context.Background(), ticks)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func alerts(t *testing.T, e *Engine) []domain.Alert {
	t.Helper()
	v, err := e.Alerts(context.Background(), 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestStrictCrossingEdgesCooldownAndOnce(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "cross", Kind: domain.CrossUp, Threshold: decimal("100"), CooldownSeconds: 10})
	put(t, e, domain.Rule{ID: "level", Kind: domain.Above, Threshold: decimal("100"), Mode: domain.Once})
	for _, tick := range []domain.Tick{
		testTick("a", "101", 0),                          // Initial level fires, crossing initializes.
		testTick("b", "100", 1), testTick("c", "101", 2), // First crossing.
		testTick("d", "102", 3),                         // No repeat while true.
		testTick("e", "99", 4), testTick("f", "101", 5), // Edge suppressed by cooldown.
		testTick("g", "102", 20),                           // Cooldown expiry alone does not fire.
		testTick("h", "100", 21), testTick("i", "101", 22), // Rearmed crossing.
	} {
		submit(t, e, tick)
	}
	got := alerts(t, e)
	if len(got) != 3 {
		t.Fatalf("alerts=%+v", got)
	}
	want := map[string]string{"level": "a", "cross": "i"}
	counts := map[string]int{}
	for _, a := range got {
		counts[a.RuleID]++
		if a.TickID != "c" && want[a.RuleID] != a.TickID {
			t.Fatalf("unexpected %+v", a)
		}
	}
	if counts["level"] != 1 || counts["cross"] != 2 {
		t.Fatal(counts)
	}
	rules, err := e.RulesPage(context.Background(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rules {
		if r.ID == "level" && (!r.Spent || r.FiredCount != 1) {
			t.Fatalf("once state %+v", r)
		}
	}
}

func TestDuplicateConflictEqualTimestampAndStale(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "cross", Kind: domain.CrossUp, Threshold: decimal("100")})
	a := testTick("a", "99", 0)
	b := testTick("b", "101", 0)
	if r := submit(t, e, a, b, a, b); r.Accepted != 2 || r.Duplicates != 2 || r.Alerts != 1 {
		t.Fatalf("%+v", r)
	}
	conflict := a
	conflict.Price = decimal("105")
	if _, err := e.Submit(context.Background(), []domain.Tick{testTick("would-rollback", "90", 1), conflict}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict: %v", err)
	}
	quotes, _ := e.Snapshot(context.Background())
	if len(quotes) != 1 || quotes[0].Price != b.Price {
		t.Fatal(quotes)
	}
	if r := submit(t, e, testTick("would-rollback", "90", 1)); r.Duplicates != 0 || r.Accepted != 1 {
		t.Fatalf("rolled-back identity committed: %+v", r)
	}
	if r := submit(t, e, testTick("late", "102", 0)); r.Stale != 1 || r.Accepted != 0 {
		t.Fatalf("%+v", r)
	}
	if r := submit(t, e, testTick("late", "102", 0)); r.Duplicates != 1 || r.Results[0].Reason != "originally_stale" {
		t.Fatalf("%+v", r)
	}
}

func TestSequenceIsScopedBySourceAndInstrument(t *testing.T) {
	e := openTest(t, Options{})
	a := testTick("a", "100", 0)
	a.Sequence = 10
	b := testTick("b", "101", 1)
	b.Sequence = 9
	c := b
	c.ID = "c"
	c.Source = "other"
	d := b
	d.ID = "d"
	d.Instrument = "ETH/USD"
	r := submit(t, e, a, b, c, d)
	if r.Accepted != 3 || r.Stale != 1 {
		t.Fatalf("%+v", r)
	}
	noseq := testTick("e", "102", 2)
	submit(t, e, noseq)
	f := testTick("f", "103", 3)
	f.Sequence = 10
	if r := submit(t, e, f); r.Stale != 1 {
		t.Fatal("unsequenced tick erased highwater")
	}
}

func TestSourceIndependentCrossing(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "r", Kind: domain.CrossUp, Threshold: decimal("100")})
	a := testTick("a", "99", 0)
	b := testTick("b", "101", 1)
	b.Source = "other"
	if r := submit(t, e, a, b); r.Alerts != 0 {
		t.Fatalf("crossed between unrelated sources: %+v", r)
	}
	c := testTick("c", "101", 2)
	if r := submit(t, e, c); r.Alerts != 1 {
		t.Fatalf("%+v", r)
	}
}

func TestWindowUsesLastSampleAtOrBeforeCutoff(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "pct", Kind: domain.PercentUp, ChangeBPS: 100, WindowSeconds: 10})
	r := submit(t, e, testTick("a", "100", 0), testTick("b", "100.5", 5), testTick("c", "101", 9))
	if r.Alerts != 0 {
		t.Fatal("fired before full window warmup")
	}
	r = submit(t, e, testTick("d", "101", 10), testTick("e", "101.1", 11), testTick("f", "101.505", 15))
	if r.Alerts != 1 {
		t.Fatalf("inclusive 100bps edge should fire once: %+v", r)
	}
	// At t=16 the baseline is 100.5 (t=5), not the first point inside the window (t=9).
	if r := submit(t, e, testTick("g", "101.49", 16), testTick("h", "101.505", 17)); r.Alerts != 1 {
		t.Fatalf("exact 1%% crossing failed: %+v", r)
	}
}

func TestPercentExactHighPrices(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "pct", Kind: domain.PercentDown, ChangeBPS: 1, WindowSeconds: 1})
	r := submit(t, e, testTick("a", "90000000000", 0), testTick("b", "89991000000", 1))
	if r.Alerts != 1 {
		t.Fatalf("overflow or precision loss: %+v", r)
	}
}

func TestReopenPreservesOnceDedupeEdgesHistoryOutboxAndCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	options := Options{EnableOutbox: true, Clock: func() time.Time { return baseTime }}
	e, err := Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	put(t, e, domain.Rule{ID: "once", Kind: domain.Above, Threshold: decimal("100"), Mode: domain.Once})
	put(t, e, domain.Rule{ID: "edge", Kind: domain.CrossUp, Threshold: decimal("100")})
	put(t, e, domain.Rule{ID: "pct", Kind: domain.PercentUp, ChangeBPS: 100, WindowSeconds: 10})
	a, b := testTick("a", "99", 0), testTick("b", "101", 1)
	submit(t, e, a, b)
	first := alerts(t, e)
	if len(first) != 2 {
		t.Fatal(first)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	if r := submit(t, e, a, b); r.Duplicates != 2 || r.Alerts != 0 {
		t.Fatalf("%+v", r)
	}
	r := submit(t, e, testTick("c", "102", 10))
	if r.Alerts != 1 {
		t.Fatalf("history did not survive: %+v", r)
	}
	got := alerts(t, e)
	if len(got) != 3 || got[2].Cursor != 3 || got[0].ID != first[0].ID {
		t.Fatal(got)
	}
	pending, err := e.Pending(context.Background(), 100)
	if err != nil || len(pending) != 3 {
		t.Fatalf("%v %v", pending, err)
	}
}

func TestTransactionFailureNeverAdvancesMemoryOrDurableState(t *testing.T) {
	e := openTest(t, Options{EnableOutbox: true})
	put(t, e, domain.Rule{ID: "r", Kind: domain.Above, Threshold: decimal("100"), Mode: domain.Once})
	errInjected := errors.New("injected before commit")
	e.beforeCommit = func() error { return errInjected }
	if _, err := e.Submit(context.Background(), []domain.Tick{testTick("a", "101", 0)}); !errors.Is(err, errInjected) {
		t.Fatal(err)
	}
	if len(alerts(t, e)) != 0 || e.Stats().AcceptedTicks != 0 || e.Stats().LastCursor != 0 {
		t.Fatalf("failed transaction leaked state: %+v", e.Stats())
	}
	e.beforeCommit = nil
	r := submit(t, e, testTick("a", "101", 0))
	if r.Accepted != 1 || r.Alerts != 1 || r.LastCursor != 1 {
		t.Fatalf("rollback lost identity/once/edge state: %+v", r)
	}
}

func TestCapacityFailureIsAtomicAndHistoryBoundIsGlobal(t *testing.T) {
	e := openTest(t, Options{MaxHistoryPoints: 3, MaxInstruments: 5})
	put(t, e, domain.Rule{ID: "r", Kind: domain.PercentUp, ChangeBPS: 100, WindowSeconds: 10})
	a := testTick("a", "100", 0)
	b := testTick("b", "101", 1)
	submit(t, e, a, b)
	c := testTick("c", "100", 2)
	d := testTick("d", "100", 3)
	d.Instrument = "ETH/USD"
	if _, err := e.Submit(context.Background(), []domain.Tick{c, d}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("expected global capacity error, got %v", err)
	}
	if r := submit(t, e, c); r.Accepted != 1 || r.Duplicates != 0 {
		t.Fatalf("partially committed before cap failure: %+v", r)
	}
	if e.Stats().HistoryPoints != 3 {
		t.Fatal(e.Stats())
	}
	// A later event can evict obsolete history and recover without changing semantics.
	if r := submit(t, e, testTick("recovered", "100", 20)); r.Accepted != 1 {
		t.Fatal(r)
	}
}

func TestRuleCreationIdempotentAndDeletedIDsTombstoned(t *testing.T) {
	e := openTest(t, Options{})
	r := domain.Rule{ID: "r", Name: "one", Instrument: "BTC/USD", Kind: domain.Above, Threshold: decimal("100"), Mode: domain.Once}
	a, err := e.PutRule(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.PutRule(context.Background(), r)
	if err != nil || a != b {
		t.Fatalf("%+v %v", b, err)
	}
	r.Threshold = decimal("101")
	if _, err := e.PutRule(context.Background(), r); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := e.DeleteRule(context.Background(), "r"); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteRule(context.Background(), "r"); err != nil {
		t.Fatal("delete retry not idempotent", err)
	}
	if _, err := e.PutRule(context.Background(), r); !errors.Is(err, ErrConflict) {
		t.Fatal("tombstone reused", err)
	}
}

func TestNewRuleInitializesOnNextNonduplicateTick(t *testing.T) {
	e := openTest(t, Options{})
	a := testTick("a", "110", 0)
	submit(t, e, a)
	put(t, e, domain.Rule{ID: "level", Kind: domain.Above, Threshold: decimal("100")})
	put(t, e, domain.Rule{ID: "cross", Kind: domain.CrossUp, Threshold: decimal("100")})
	if r := submit(t, e, a); r.Alerts != 0 {
		t.Fatal(r)
	}
	if r := submit(t, e, testTick("b", "110", 1)); r.Alerts != 1 {
		t.Fatal(r)
	}
	if r := submit(t, e, testTick("c", "100", 2), testTick("d", "101", 3)); r.Alerts != 2 {
		t.Fatal(r)
	}
}

func TestOutboxRetryScheduleTerminalStateAndReopen(t *testing.T) {
	clock := baseTime
	e := openTest(t, Options{EnableOutbox: true, Clock: func() time.Time { return clock }})
	put(t, e, domain.Rule{ID: "r", Kind: domain.Above, Threshold: decimal("100")})
	submit(t, e, testTick("a", "101", 0))
	items, _ := e.Pending(context.Background(), 10)
	if len(items) != 1 {
		t.Fatal(items)
	}
	id := items[0].Alert.ID
	u := domain.DeliveryUpdate{Attempts: 1, NextAttemptAt: clock.Add(time.Second), LastError: "temporary"}
	if err := e.MarkDelivery(context.Background(), id, u); err != nil {
		t.Fatal(err)
	}
	if err := e.MarkDelivery(context.Background(), id, u); err != nil {
		t.Fatal("same acknowledgement retry", err)
	}
	items, _ = e.Pending(context.Background(), 10)
	if len(items) != 0 {
		t.Fatal("retry became due too early")
	}
	clock = clock.Add(time.Second)
	items, _ = e.Pending(context.Background(), 10)
	if len(items) != 1 || items[0].Attempts != 1 {
		t.Fatal(items)
	}
	u = domain.DeliveryUpdate{Attempts: 2, Dead: true, LastError: "permanent"}
	if err := e.MarkDelivery(context.Background(), id, u); err != nil {
		t.Fatal(err)
	}
	items, _ = e.Pending(context.Background(), 10)
	if len(items) != 0 {
		t.Fatal(items)
	}
	all, err := e.Deliveries(context.Background(), 0, 10)
	if err != nil || len(all) != 1 || !all[0].Dead {
		t.Fatalf("%v %v", all, err)
	}
	if e.Stats().DeadDeliveries != 1 || e.Stats().PendingDeliveries != 0 {
		t.Fatal(e.Stats())
	}
}

func TestConcurrentIdenticalSubmissionsProduceOneAlert(t *testing.T) {
	e := openTest(t, Options{QueueSize: 4})
	put(t, e, domain.Rule{ID: "r", Kind: domain.Above, Threshold: decimal("100")})
	var wg sync.WaitGroup
	errs := make(chan error, 100)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.Submit(context.Background(), []domain.Tick{testTick("same", "101", 0)})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(alerts(t, e)) != 1 || e.Stats().AcceptedTicks != 1 || e.Stats().DuplicateTicks != 99 {
		t.Fatal(e.Stats())
	}
}

func TestSecondWriterCannotOpenDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	e, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	other, err := Open(path, Options{})
	if err == nil {
		_ = other.Close()
		t.Fatal("second process acquired writer database")
	}
}

func TestCancellationAfterAdmissionReturnsUnknownAndRetryFindsCommit(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "r", Kind: domain.Above, Threshold: decimal("100")})
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.beforeCommit = func() error { once.Do(func() { close(entered) }); <-release; return nil }
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := e.Submit(ctx, []domain.Tick{testTick("a", "101", 0)}); result <- err }()
	<-entered
	cancel()
	if err := <-result; !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("expected admitted outcome unknown: %v", err)
	}
	close(release)
	r := submit(t, e, testTick("a", "101", 0))
	if r.Duplicates != 1 || r.Alerts != 0 {
		t.Fatalf("retry failed durable idempotency: %+v", r)
	}
	if len(alerts(t, e)) != 1 {
		t.Fatal("alert disappeared or duplicated")
	}
}

func TestCanceledBeforeAdmissionCannotWrite(t *testing.T) {
	e := openTest(t, Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.Submit(ctx, []domain.Tick{testTick("a", "100", 0)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v", err)
	}
	if e.Stats().AcceptedTicks != 0 {
		t.Fatal("canceled request wrote state")
	}
}

func TestRulesPageHasExclusiveStableCursor(t *testing.T) {
	e := openTest(t, Options{})
	for _, id := range []string{"a", "b", "c"} {
		put(t, e, domain.Rule{ID: id, Kind: domain.Above, Threshold: decimal("100")})
	}
	page, err := e.RulesPage(context.Background(), "", 2)
	if err != nil || len(page) != 2 || page[0].ID != "a" || page[1].ID != "b" {
		t.Fatalf("%+v %v", page, err)
	}
	page, err = e.RulesPage(context.Background(), "b", 2)
	if err != nil || len(page) != 1 || page[0].ID != "c" {
		t.Fatalf("%+v %v", page, err)
	}
	page, err = e.RulesPage(context.Background(), "bb", 2)
	if err != nil || len(page) != 1 || page[0].ID != "c" {
		t.Fatalf("%+v %v", page, err)
	}
	page, err = e.RulesPage(context.Background(), "c", 2)
	if err != nil || len(page) != 0 {
		t.Fatalf("%+v %v", page, err)
	}
}

func TestThresholdIndexMatchesNaiveReference(t *testing.T) {
	e := openTest(t, Options{})
	type ref struct {
		r           domain.Rule
		prev        int
		initialized bool
		condition   bool
	}
	refs := []ref{}
	for _, kind := range []string{domain.Above, domain.Below, domain.CrossUp, domain.CrossDown} {
		for threshold := 90; threshold <= 110; threshold++ {
			r := domain.Rule{ID: fmt.Sprintf("%s-%d", kind, threshold), Name: "reference", Instrument: "BTC/USD", Kind: kind, Threshold: domain.Decimal(int64(threshold) * domain.Scale), Mode: domain.Edge}
			put(t, e, r)
			refs = append(refs, ref{r: r})
		}
	}
	want := map[string]bool{}
	random := rand.New(rand.NewSource(44))
	for n := 0; n < 150; n++ {
		price := 85 + random.Intn(31)
		id := fmt.Sprint(n)
		for j := range refs {
			r := &refs[j]
			threshold := int(r.r.Threshold / domain.Decimal(domain.Scale))
			cond := false
			fire := false
			switch r.r.Kind {
			case domain.Above:
				cond = price > threshold
				fire = cond && (!r.initialized || !r.condition)
			case domain.Below:
				cond = price < threshold
				fire = cond && (!r.initialized || !r.condition)
			case domain.CrossUp:
				fire = r.initialized && r.prev <= threshold && price > threshold
			case domain.CrossDown:
				fire = r.initialized && r.prev >= threshold && price < threshold
			}
			if fire {
				want[r.r.ID+"/"+id] = true
			}
			r.initialized = true
			r.prev = price
			r.condition = cond
		}
		submit(t, e, testTick(id, fmt.Sprint(price), n))
	}
	got := map[string]bool{}
	cursor := uint64(0)
	for {
		page, err := e.Alerts(context.Background(), cursor, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, a := range page {
			got[a.RuleID+"/"+a.TickID] = true
			cursor = a.Cursor
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("optimized index mismatch: got %d, want %d", len(got), len(want))
	}
}

func TestDeleteReleasesHistoryAndKeepsShorterBaseline(t *testing.T) {
	e := openTest(t, Options{MaxHistoryPoints: 4})
	put(t, e, domain.Rule{ID: "long", Kind: domain.PercentUp, WindowSeconds: 60, ChangeBPS: 100})
	put(t, e, domain.Rule{ID: "short", Kind: domain.PercentUp, WindowSeconds: 2, ChangeBPS: 100})
	submit(t, e, testTick("a", "99", 0), testTick("b", "100", 1), testTick("c", "100", 2), testTick("d", "100", 3))
	if err := e.DeleteRule(context.Background(), "long"); err != nil {
		t.Fatal(err)
	}
	if n := e.Stats().HistoryPoints; n != 3 {
		t.Fatalf("after shrinking window: %d samples", n)
	}
	if r := submit(t, e, testTick("e", "101", 4)); r.Alerts != 1 {
		t.Fatalf("lost short window baseline: %+v", r)
	}
	if err := e.DeleteRule(context.Background(), "short"); err != nil {
		t.Fatal(err)
	}
	if n := e.Stats().HistoryPoints; n != 1 {
		t.Fatalf("only the latest quote should remain, got %d", n)
	}
	other := testTick("f", "99", 5)
	other.Instrument = "ETH/USD"
	submit(t, e, other)
}

func TestSpentWindowFreesOtherSourcesAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "once.db")
	e, err := Open(path, Options{MaxHistoryPoints: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	put(t, e, domain.Rule{ID: "once", Kind: domain.PercentUp, Mode: domain.Once, WindowSeconds: 60, ChangeBPS: 100})
	other := testTick("d", "100", 0)
	other.Source = "second"
	submit(t, e, testTick("a", "100", 0), testTick("b", "100", 1), testTick("c", "100", 2), other)
	other.ID, other.Price, other.Time = "e", decimal("101"), baseTime.Add(time.Minute)
	e.beforeCommit = func() error { return errors.New("rollback") }
	if _, err := e.Submit(context.Background(), []domain.Tick{other}); err == nil || e.Stats().HistoryPoints != 4 {
		t.Fatalf("failed transaction changed history: %v %+v", err, e.Stats())
	}
	e.beforeCommit = nil
	if r := submit(t, e, other); r.Alerts != 1 || e.Stats().HistoryPoints != 2 {
		t.Fatal(r, e.Stats())
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, Options{MaxHistoryPoints: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	third := testTick("f", "100", 2)
	third.Instrument = "ETH/USD"
	submit(t, reopened, third)
}

func TestAlertLimitRollsBackOutboxAndIdentity(t *testing.T) {
	e := openTest(t, Options{MaxAlertsPerBatch: 1, EnableOutbox: true})
	put(t, e, domain.Rule{ID: "level", Kind: domain.Above, Threshold: decimal("100")})
	ticks := []domain.Tick{testTick("a", "101", 0), testTick("b", "99", 1), testTick("c", "101", 2)}
	if _, err := e.Submit(context.Background(), ticks); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	if s := e.Stats(); s.LastCursor != 0 || s.PendingDeliveries != 0 || s.AcceptedTicks != 0 {
		t.Fatal(s)
	}
	for _, part := range [][]domain.Tick{ticks[:2], ticks[2:]} {
		if r := submit(t, e, part...); r.Alerts != 1 || r.Accepted != len(part) {
			t.Fatal(r)
		}
	}
}

func TestUnrelatedEditLeavesIndexCurrent(t *testing.T) {
	e := openTest(t, Options{})
	put(t, e, domain.Rule{ID: "btc", Kind: domain.Above, Threshold: decimal("100")})
	submit(t, e, testTick("a", "99", 0))
	put(t, e, domain.Rule{ID: "eth", Instrument: "ETH/USD", Kind: domain.Above, Threshold: decimal("100")})
	stream := e.streams[streamKey("test", "BTC/USD")]
	if stream.Revision != e.indexes["BTC/USD"].revision {
		t.Fatal("ETH edit invalidated BTC")
	}
}
