package delivery

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

const testSecret = "local-test-signing-secret-only"

type memoryStore struct {
	mu              sync.Mutex
	items           map[string]domain.OutboxItem
	marks           chan domain.DeliveryUpdate
	pendingFailures int
	markFailures    int
}

func sampleStore() *memoryStore {
	now := time.Date(2026, 12, 12, 8, 12, 0, 0, time.UTC)
	alert := domain.Alert{Cursor: 1, ID: strings.Repeat("a", 64), RuleID: "btc-rise", Instrument: "BTC/USD", Kind: "above", Price: domain.Decimal(101 * domain.Scale), Time: now, CreatedAt: now, TickID: "tick-1", Source: "test", Reason: "price crossed configured threshold"}
	return &memoryStore{items: map[string]domain.OutboxItem{alert.ID: {Alert: alert}}, marks: make(chan domain.DeliveryUpdate, 64)}
}

func (s *memoryStore) Pending(ctx context.Context, limit int) ([]domain.OutboxItem, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingFailures > 0 {
		s.pendingFailures--
		return nil, errors.New("injected read failure")
	}
	var items []domain.OutboxItem
	for _, item := range s.items {
		if !item.Delivered && !item.Dead && !item.NextAttemptAt.After(time.Now()) {
			items = append(items, item)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Alert.Cursor < items[j].Alert.Cursor })
	if len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (s *memoryStore) MarkDelivery(ctx context.Context, id string, update domain.DeliveryUpdate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markFailures > 0 {
		s.markFailures--
		return errors.New("injected write failure")
	}
	item, ok := s.items[id]
	if !ok {
		return errors.New("missing alert")
	}
	item.Attempts = update.Attempts
	item.NextAttemptAt = update.NextAttemptAt
	item.Delivered = update.Delivered
	item.Dead = update.Dead
	item.LastError = update.LastError
	s.items[id] = item
	s.marks <- update
	return nil
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func testWorker(t *testing.T, endpoint string, store Store) *Worker {
	t.Helper()
	w, err := New(Config{URL: endpoint, Secret: testSecret, AllowPrivate: true, PollInterval: 5 * time.Millisecond, BaseBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond, Timeout: 200 * time.Millisecond, MaxAttempts: 3}, store, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func runToTerminal(t *testing.T, worker *Worker, store *memoryStore) domain.DeliveryUpdate {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case update := <-store.marks:
			if !update.Delivered && !update.Dead {
				continue
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Run returned %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("dispatcher did not stop after cancellation")
			}
			return update
		case err := <-done:
			t.Fatalf("dispatcher stopped before terminal delivery: %v", err)
		case <-timer.C:
			t.Fatal("dispatcher did not produce terminal delivery")
		}
	}
}

func TestRetryUsesStableBodyAndIDAndValidSignature(t *testing.T) {
	store := sampleStore()
	var mu sync.Mutex
	var bodies, keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Error("request method or content type is wrong")
		}
		mac := hmac.New(sha256.New, []byte(testSecret))
		_, _ = mac.Write([]byte(r.Header.Get("X-Pulse-Timestamp") + "."))
		_, _ = mac.Write(body)
		want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		if !hmac.Equal([]byte(want), []byte(r.Header.Get("X-Pulse-Signature"))) {
			t.Error("invalid signature")
		}
		if r.Header.Get("X-Alert-ID") != r.Header.Get("Idempotency-Key") {
			t.Error("stable alert headers disagree")
		}
		mu.Lock()
		bodies = append(bodies, string(body))
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		attempt := len(bodies)
		mu.Unlock()
		if attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	worker := testWorker(t, server.URL, store)
	update := runToTerminal(t, worker, store)
	if !update.Delivered || update.Attempts != 2 || update.Dead {
		t.Fatalf("unexpected update: %+v", update)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 || bodies[0] != bodies[1] || keys[0] != keys[1] || keys[0] == "" {
		t.Fatalf("retry changed payload or identity: bodies=%v keys=%v", bodies, keys)
	}
	stats := worker.Stats()
	if stats.Attempts != 2 || stats.Delivered != 1 || stats.Retried != 1 || stats.InFlight {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestPermanentClientErrorDeadLettersImmediately(t *testing.T) {
	store := sampleStore()
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	update := runToTerminal(t, testWorker(t, server.URL, store), store)
	if !update.Dead || update.Delivered || update.Attempts != 1 || calls.Load() != 1 {
		t.Fatalf("unexpected terminal error: %+v calls=%d", update, calls.Load())
	}
}

func TestMaxAttemptsDeadLettersRetryableFailure(t *testing.T) {
	store := sampleStore()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
	defer server.Close()
	worker := testWorker(t, server.URL, store)
	update := runToTerminal(t, worker, store)
	if !update.Dead || update.Attempts != 3 || worker.Stats().Retried != 2 {
		t.Fatalf("unexpected exhausted retry state: %+v", update)
	}
}

func TestRedirectNeverReachesSecondDestination(t *testing.T) {
	var redirected atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	store := sampleStore()
	update := runToTerminal(t, testWorker(t, origin.URL, store), store)
	if !update.Dead || redirected.Load() != 0 || update.Attempts != 1 {
		t.Fatalf("redirect was not blocked: %+v, calls=%d", update, redirected.Load())
	}
}

func TestPersistenceFailureDoesNotResendHTTPWithinProcess(t *testing.T) {
	store := sampleStore()
	store.pendingFailures = 1
	store.markFailures = 1
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	worker := testWorker(t, server.URL, store)
	update := runToTerminal(t, worker, store)
	if !update.Delivered || calls.Load() != 1 || worker.Stats().StoreErrors != 2 {
		t.Fatalf("persistence retry resent request: %+v calls=%d stats=%+v", update, calls.Load(), worker.Stats())
	}
}

func TestSlowReceiverTimesOut(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sampleStore()
	worker := testWorker(t, server.URL, store)
	worker.cfg.MaxAttempts = 1
	worker.client.Timeout = 30 * time.Millisecond
	update := runToTerminal(t, worker, store)
	if !update.Dead || update.Attempts != 1 || update.LastError != "webhook request timed out" {
		t.Fatalf("request timeout was not recorded: %+v", update)
	}
}

func TestCancellationLeavesUncertainDeliveryPending(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sampleStore()
	worker := testWorker(t, server.URL, store)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("request did not start")
	}
	if err := worker.Run(ctx); err == nil {
		t.Error("a second dispatcher Run unexpectedly started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected cancellation result: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not stop dispatcher")
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, item := range store.items {
		if item.Delivered || item.Dead || item.Attempts != 0 {
			t.Fatalf("uncertain request should remain pending: %+v", item)
		}
	}
}

func TestRetryAfterAndBackoffBounds(t *testing.T) {
	now := time.Date(2026, 12, 12, 8, 12, 0, 0, time.UTC)
	cases := []struct {
		name    string
		attempt int
		header  string
		want    time.Duration
	}{
		{"initial", 1, "", time.Second},
		{"exponential", 3, "", 4 * time.Second},
		{"seconds", 1, "12", 12 * time.Second},
		{"date", 1, now.Add(20 * time.Second).Format(http.TimeFormat), 20 * time.Second},
		{"past", 1, now.Add(-20 * time.Second).Format(http.TimeFormat), time.Second},
		{"capped-seconds", 1, "9999999999999", time.Minute},
		{"capped-date", 1, now.Add(time.Hour).Format(http.TimeFormat), time.Minute},
		{"capped-attempt", 1000, "", time.Minute},
		{"negative", 1, "-10", time.Second},
		{"invalid", 1, "later", time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := retryDelay(tc.attempt, tc.header, now, time.Second, time.Minute, 1)
			if got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
	if d := retryDelay(3, "", now, time.Second, time.Minute, 0); d != 2*time.Second {
		t.Fatalf("equal jitter lower bound = %v", d)
	}
}

func TestConfigurationAndDisabledWorker(t *testing.T) {
	disabled, err := New(Config{}, nil, nil)
	if err != nil || disabled.Run(context.Background()) != nil || disabled.Stats().Enabled {
		t.Fatalf("empty URL must disable delivery: %v", err)
	}
	cases := []Config{
		{URL: "https://example.com", Secret: "short"},
		{URL: "http://example.com", Secret: testSecret},
		{URL: "http://8.8.8.8", Secret: testSecret, AllowPrivate: true},
		{URL: "https://user:password@example.com", Secret: testSecret},
		{URL: "https://example.com/#fragment", Secret: testSecret},
		{URL: "https://127.0.0.1", Secret: testSecret},
		{URL: "https://169.254.169.254", Secret: testSecret, AllowPrivate: true},
		{URL: "https://example.com", Secret: testSecret, AllowedHosts: []string{"elsewhere.example"}},
		{URL: "https://example.com", Secret: testSecret, AllowedHosts: []string{"*.example.com"}},
		{URL: "https://example.com", Secret: testSecret, MaxAttempts: -1},
		{URL: "https://example.com", Secret: testSecret, Timeout: -time.Second},
		{URL: "https://example.com", Secret: testSecret, BaseBackoff: time.Minute, MaxBackoff: time.Second},
		{URL: "https://example.com:99999", Secret: testSecret},
	}
	for _, cfg := range cases {
		if w, err := New(cfg, sampleStore(), quietLogger()); err == nil {
			w.transport.CloseIdleConnections()
			t.Errorf("accepted invalid config for %q", cfg.URL)
		}
	}
	if _, err := New(Config{URL: "https://example.com", Secret: testSecret}, nil, quietLogger()); err == nil {
		t.Error("enabled webhook accepted nil store")
	}
	worker, err := New(Config{URL: "https://EXAMPLE.com", Secret: testSecret, AllowedHosts: []string{"example.com"}}, sampleStore(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	worker.transport.CloseIdleConnections()
	if worker.transport.Proxy != nil {
		t.Error("environment proxy must not bypass destination checks")
	}
}

func TestTransportErrorsDoNotExposeURLSecrets(t *testing.T) {
	store := sampleStore()
	worker := testWorker(t, "http://127.0.0.1:1/hook?secret=DO-NOT-PERSIST", store)
	worker.cfg.MaxAttempts = 1
	update := runToTerminal(t, worker, store)
	if strings.Contains(update.LastError, "DO-NOT-PERSIST") || strings.Contains(update.LastError, "127.0.0.1") || !update.Dead {
		t.Fatalf("unsafe transport error: %+v", update)
	}
}
