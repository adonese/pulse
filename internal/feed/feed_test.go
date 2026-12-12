package feed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
	"github.com/adonese/pulse/internal/rules"
	"github.com/coder/websocket"
)

func testConfig(url string) Config {
	return Config{
		URL: url, APIKey: "test-key-never-log", Symbols: []string{"BTC/USD"},
		BatchSize: 16, FlushInterval: 5 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, ReadTimeout: 2 * time.Second,
		ShutdownTimeout: 300 * time.Millisecond,
		ReconnectMin:    10 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		AllowInsecureLoopback: true,
	}
}

func newServer(t *testing.T, handler func(context.Context, *websocket.Conn, *http.Request)) string {
	t.Helper()
	serverCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wg.Add(1)
		defer wg.Done()
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		handler(serverCtx, conn, r)
	}))
	t.Cleanup(func() { cancel(); srv.Close(); wg.Wait() })
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func receiveSubscription(ctx context.Context, conn *websocket.Conn) (map[string]any, error) {
	_, data, err := conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	var request map[string]any
	err = json.Unmarshal(data, &request)
	return request, err
}

func writeFrame(ctx context.Context, conn *websocket.Conn, raw string) error {
	return conn.Write(ctx, websocket.MessageText, []byte(raw))
}

const success = `{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD","exchange":"TEST"}],"fails":[]}`
const price1 = `{"event":"price","symbol":"BTC/USD","exchange":"TEST","currency":"USD","type":"Digital Currency","timestamp":1797063132,"price":101.12345678}`
const price2 = `{"event":"price","symbol":"BTC/USD","exchange":"TEST","timestamp":1797063132,"price":"101.12345679"}`

func serveHeartbeat(ctx context.Context, conn *websocket.Conn, observed chan<- struct{}) {
	for {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var request struct {
			Action string `json:"action"`
		}
		if json.Unmarshal(raw, &request) != nil {
			continue
		}
		if request.Action == "heartbeat" {
			if observed != nil {
				select {
				case observed <- struct{}{}:
				default:
				}
			}
			if writeFrame(ctx, conn, `{"event":"heartbeat","status":"ok"}`) != nil {
				return
			}
		}
	}
}

func startClient(t *testing.T, client *Client) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()
	t.Cleanup(cancel)
	return cancel, done
}

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("timed out waiting for feed condition")
		case <-ticker.C:
		}
	}
}

func stopClient(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("feed did not stop")
	}
}

func TestSubscribeHeartbeatAndExactSameSecondPrices(t *testing.T) {
	requests := make(chan map[string]any, 1)
	headers := make(chan string, 1)
	heartbeat := make(chan struct{}, 1)
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, r *http.Request) {
		headers <- r.Header.Get("X-TD-APIKEY")
		request, err := receiveSubscription(ctx, conn)
		if err != nil {
			return
		}
		requests <- request
		for _, raw := range []string{success, price1, price2} {
			if writeFrame(ctx, conn, raw) != nil {
				return
			}
		}
		serveHeartbeat(ctx, conn, heartbeat)
	})
	var mu sync.Mutex
	var received []domain.Tick
	client, err := New(testConfig(url), func(_ context.Context, ticks []domain.Tick) error {
		mu.Lock()
		defer mu.Unlock()
		received = append(received, ticks...)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	eventually(t, func() bool { return client.Stats().Submitted == 2 && client.Stats().Heartbeats > 0 })
	request := <-requests
	if request["action"] != "subscribe" || request["params"].(map[string]any)["symbols"] != "BTC/USD" {
		t.Fatalf("bad subscription: %#v", request)
	}
	if key := <-headers; key != "test-key-never-log" {
		t.Fatal("API key was not supplied in header")
	}
	mu.Lock()
	if len(received) != 2 {
		t.Fatalf("got %d ticks", len(received))
	}
	if received[0].Price.String() != "101.12345678" || received[1].Price.String() != "101.12345679" {
		t.Fatal("prices lost precision")
	}
	if received[0].ID == received[1].ID || received[0].Time != received[1].Time {
		t.Fatal("same-second updates collapsed")
	}
	if received[0].Instrument != "BTC/USD@TEST" || received[0].Sequence != 0 || received[0].Source != "twelvedata" {
		t.Fatal("bad normalization")
	}
	mu.Unlock()
	state := client.Stats()
	if received[0].ReceivedAt.IsZero() || !received[1].ReceivedAt.Equal(state.LastPriceAt) {
		t.Fatal("price lost its WebSocket receipt time")
	}
	if state.LastArrivalLagSeconds != state.LastPriceAt.Sub(received[1].Time).Seconds() ||
		state.MaxArrivalLagSeconds < state.LastArrivalLagSeconds ||
		state.LastCommitLagSeconds <= 0 || state.MaxCommitLagSeconds < state.LastCommitLagSeconds {
		t.Fatalf("unexpected feed latency measurements: %+v", state)
	}
	if !state.Subscribed || state.Pending != 0 || state.ParseErrors != 0 {
		t.Fatalf("bad state: %+v", state)
	}
	stopClient(t, cancel, done)
}

func TestRetriesPreserveBatchIDsAndOrdering(t *testing.T) {
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		for _, raw := range []string{success, price1, price2} {
			if writeFrame(ctx, conn, raw) != nil {
				return
			}
		}
		serveHeartbeat(ctx, conn, nil)
	})
	var mu sync.Mutex
	var attempts [][]domain.Tick
	client, err := New(testConfig(url), func(_ context.Context, ticks []domain.Tick) error {
		mu.Lock()
		defer mu.Unlock()
		attempts = append(attempts, append([]domain.Tick(nil), ticks...))
		if len(attempts) == 1 {
			return errors.New("ambiguous commit result")
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	eventually(t, func() bool { return client.Stats().Submitted == 2 })
	mu.Lock()
	if len(attempts) != 2 || len(attempts[0]) != 2 || len(attempts[1]) != 2 {
		t.Fatalf("bad retries: %#v", attempts)
	}
	for i := range attempts[0] {
		if attempts[0][i] != attempts[1][i] {
			t.Fatal("retry changed a tick")
		}
	}
	mu.Unlock()
	if client.Stats().SubmitErrors != 1 {
		t.Fatal("submit failure not counted")
	}
	stopClient(t, cancel, done)
}

func TestBackpressureDoesNotDropAndHeartbeatContinues(t *testing.T) {
	heartbeats := make(chan struct{}, 1)
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		if writeFrame(ctx, conn, success) != nil {
			return
		}
		for i := 0; i < 100; i++ {
			if writeFrame(ctx, conn, fmt.Sprintf(`{"event":"price","symbol":"BTC/USD","exchange":"TEST","timestamp":1797063132,"price":%d}`, i+1)) != nil {
				return
			}
		}
		serveHeartbeat(ctx, conn, heartbeats)
	})
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	var received atomic.Int64
	cfg := testConfig(url)
	cfg.BatchSize = 1
	client, err := New(cfg, func(ctx context.Context, ticks []domain.Tick) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
		received.Add(int64(len(ticks)))
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("submit not entered")
	}
	select {
	case <-heartbeats:
	case <-time.After(time.Second):
		t.Fatal("heartbeat blocked behind submission")
	}
	state := client.Stats()
	if state.Pending == 0 || state.Pending > 6 {
		t.Fatalf("unbounded or missing backpressure: %+v", state)
	}
	close(gate)
	eventually(t, func() bool { return client.Stats().Submitted == 100 })
	if received.Load() != 100 || client.Stats().RejectedFrames != 0 {
		t.Fatal("backpressure discarded ticks")
	}
	stopClient(t, cancel, done)
}

func TestReconnectResubscribesWithoutInventingSourceDedupe(t *testing.T) {
	var connections atomic.Int64
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		n := connections.Add(1)
		if writeFrame(ctx, conn, success) != nil || writeFrame(ctx, conn, price1) != nil {
			return
		}
		if n == 1 {
			return
		}
		serveHeartbeat(ctx, conn, nil)
	})
	var mu sync.Mutex
	ids := map[string]bool{}
	client, err := New(testConfig(url), func(_ context.Context, ticks []domain.Tick) error {
		mu.Lock()
		defer mu.Unlock()
		for _, tick := range ticks {
			ids[tick.ID] = true
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	eventually(t, func() bool { return client.Stats().Submitted == 2 && client.Stats().Subscribed })
	mu.Lock()
	count := len(ids)
	mu.Unlock()
	if count != 2 {
		t.Fatal("identical real events across sessions were silently deduplicated")
	}
	if client.Stats().PossibleGaps == 0 || client.Stats().Connections != 2 {
		t.Fatalf("reconnect not observable: %+v", client.Stats())
	}
	stopClient(t, cancel, done)
}

func TestMalformedAndPartialSubscriptionsAreNotReady(t *testing.T) {
	cfg := testConfig("ws://127.0.0.1:1")
	cfg.Symbols = []string{"BTC/USD", "ETH/USD"}
	client, err := New(cfg, func(context.Context, []domain.Tick) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	var frame wireFrame
	if err := json.Unmarshal([]byte(`{"event":"subscribe-status","status":"warning","success":[{"symbol":"BTC/USD"}],"fails":[{"symbol":"ETH/USD"}]}`), &frame); err != nil {
		t.Fatal(err)
	}
	client.subscriptionStatus(frame)
	if s := client.Stats(); s.Subscribed || s.SubscriptionFailures != 1 || len(s.SubscribedSymbols) != 1 {
		t.Fatalf("partial success lost: %+v", s)
	}
	frame.Status = "ok"
	frame.Fails = []byte(`[]`)
	frame.Success = []byte(`["bad"]`)
	client.subscriptionStatus(frame)
	if s := client.Stats(); s.Subscribed || s.ParseErrors != 1 {
		t.Fatalf("malformed status treated as success: %+v", s)
	}
	frame.Success = []byte(`[{"symbol":"BTC/USD"},{"symbol":"WRONG"}]`)
	client.subscriptionStatus(frame)
	if client.Stats().Subscribed {
		t.Fatal("wrong subscriptions accepted")
	}
	frame.Success = []byte(`[{"symbol":"BTC/USD"},{"symbol":"ETH/USD"}]`)
	client.subscriptionStatus(frame)
	if !client.Stats().Subscribed {
		t.Fatal("complete subscriptions not ready")
	}
}

func TestMalformedPriceFramesAreCounted(t *testing.T) {
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		for _, raw := range []string{success, `{"event":"price"`, `{"event":"price","symbol":"BTC/USD","timestamp":1797063132,"price":0}`, `{"event":"future-control"}`, price1} {
			if writeFrame(ctx, conn, raw) != nil {
				return
			}
		}
		serveHeartbeat(ctx, conn, nil)
	})
	client, err := New(testConfig(url), func(context.Context, []domain.Tick) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	eventually(t, func() bool { return client.Stats().Submitted == 1 })
	state := client.Stats()
	if state.ParseErrors != 2 || state.UnknownMessages != 1 || state.RejectedFrames != 2 {
		t.Fatalf("rejection accounting wrong: %+v", state)
	}
	stopClient(t, cancel, done)
}

func TestShutdownReportsUnacknowledgedWork(t *testing.T) {
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		for _, raw := range []string{success, price1} {
			if writeFrame(ctx, conn, raw) != nil {
				return
			}
		}
		serveHeartbeat(ctx, conn, nil)
	})
	entered := make(chan struct{}, 1)
	cfg := testConfig(url)
	cfg.ShutdownTimeout = 30 * time.Millisecond
	client, err := New(cfg, func(ctx context.Context, _ []domain.Tick) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("submit not called")
	}
	stopClient(t, cancel, done)
	state := client.Stats()
	if state.UnacknowledgedOnShutdown != 1 || state.Pending != 0 || state.Running || state.Connected {
		t.Fatalf("incomplete shutdown accounting: %+v", state)
	}
}

func TestAuthorizationIsTerminalAndRedacted(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("test-key-never-log secret provider response"))
	}))
	defer server.Close()
	client, err := New(testConfig("ws"+strings.TrimPrefix(server.URL, "http")), func(context.Context, []domain.Tick) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = client.Run(ctx)
	if !errors.Is(err, ErrAuthorization) || calls.Load() != 1 {
		t.Fatalf("authorization retried: %v, calls=%d", err, calls.Load())
	}
	if strings.Contains(err.Error()+client.Stats().LastError, "test-key") {
		t.Fatal("secret leaked")
	}
}

func TestNewRejectsInsecureAndSensitiveURLs(t *testing.T) {
	for _, url := range []string{"ws://example.com", "https://example.com", "wss://user:secret@example.com", "wss://example.com?apikey=secret", "http://%secret"} {
		cfg := testConfig(url)
		_, err := New(cfg, func(context.Context, []domain.Tick) error { return nil }, nil)
		if err == nil {
			t.Fatalf("accepted %s", url)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatal("invalid URL secret leaked")
		}
	}
}

func TestRedirectDoesNotForwardCredentials(t *testing.T) {
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(r.Header.Get("X-TD-APIKEY") != "")
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	client, err := New(testConfig("ws"+strings.TrimPrefix(redirect.URL, "http")), func(context.Context, []domain.Tick) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, connected, err := client.session(ctx, make(chan domain.Tick, 1))
	if err == nil || connected {
		t.Fatal("redirect was accepted")
	}
	if leaked.Load() {
		t.Fatal("redirect leaked the API-key header")
	}
}

func TestNormalizeRejectsAmbiguousOrInvalidValues(t *testing.T) {
	cases := []string{
		`{"symbol":"BTC/USD","price":1,"timestamp":null}`,
		`{"symbol":"BTC/USD","price":1,"timestamp":1797063132000}`,
		`{"symbol":"BTC/USD","price":1,"timestamp":1797063132.5}`,
		`{"symbol":"BTC/USD","price":"0.000000001","timestamp":1797063132}`,
		`{"symbol":"BTC/USD","price":"NaN","timestamp":1797063132}`,
		`{"symbol":"","exchange":"TEST","price":1,"timestamp":1797063132}`,
		`{"symbol":"A@B","exchange":"C","price":1,"timestamp":1797063132}`,
	}
	for _, raw := range cases {
		var frame wireFrame
		if err := json.Unmarshal([]byte(raw), &frame); err != nil {
			t.Fatal(err)
		}
		if _, err := normalizePrice(frame, "test-id"); err == nil {
			t.Errorf("accepted malformed price: %s", raw)
		}
	}
}

func TestReplayRetainsStableIDsAndRejectsMalformedRecords(t *testing.T) {
	input := `{"id":"one","source":"fixture","instrument":"BTC/USD","price":"1.00000001","time":"2026-12-12T12:00:00+04:00"}` + "\n" +
		`{"id":"two","source":"fixture","instrument":"BTC/USD","price":2,"time":"2026-12-12T08:00:00Z"}` + "\n"
	var ticks []domain.Tick
	err := Replay(context.Background(), strings.NewReader(input), 1, func(_ context.Context, got []domain.Tick) error { ticks = append(ticks, got...); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(ticks) != 2 || ticks[0].ID != "one" || ticks[0].Price.String() != "1.00000001" || ticks[0].Time.Location() != time.UTC {
		t.Fatalf("bad replay: %+v", ticks)
	}
	for _, input := range []string{
		`{"id":"one","source":"fixture","instrument":"BTC/USD","price":1,"time":"2026-12-12T08:00:00Z","typo":true}`,
		`{"id":"one","source":"fixture","instrument":"BTC/USD","price":1,"time":"2026-12-12T08:00:00Z"} {}`,
		`{"source":"fixture","instrument":"BTC/USD","price":1,"time":"2026-12-12T08:00:00Z"}`,
	} {
		if err := Replay(context.Background(), strings.NewReader(input), 1, func(context.Context, []domain.Tick) error { return nil }); err == nil {
			t.Errorf("accepted malformed replay: %s", input)
		}
	}
}

func TestRejectedBatchStopsIntake(t *testing.T) {
	url := newServer(t, func(ctx context.Context, conn *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, conn); err != nil {
			return
		}
		if writeFrame(ctx, conn, price1) == nil {
			serveHeartbeat(ctx, conn, nil)
		}
	})
	var calls atomic.Int64
	client, err := New(testConfig(url), func(context.Context, []domain.Tick) error {
		calls.Add(1)
		return ErrRejected
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Run(ctx); !errors.Is(err, ErrRejected) {
		t.Fatal(err)
	}
	if s := client.Stats(); s.UnacknowledgedOnShutdown != 1 || s.LastSubmitError == "" || calls.Load() != 1 {
		t.Fatal(s)
	}
}

func TestWebSocketReceiptToTraderAlert(t *testing.T) {
	e, err := engine.Open(filepath.Join(t.TempDir(), "pulse.db"), engine.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	var def rules.Definition
	if err := json.Unmarshal([]byte(`{"name":"price","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`), &def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateRule(t.Context(), "a", def, nil); err != nil {
		t.Fatal(err)
	}

	url := newServer(t, func(ctx context.Context, c *websocket.Conn, _ *http.Request) {
		if _, err := receiveSubscription(ctx, c); err != nil {
			return
		}
		if writeFrame(ctx, c, success) != nil {
			return
		}
		minute := time.Now().Truncate(time.Minute).Unix()
		frame := fmt.Sprintf(`{"event":"price","symbol":"BTC/USD","exchange":"TEST","timestamp":%d,"price":101}`, minute)
		if writeFrame(ctx, c, frame) != nil {
			return
		}
		serveHeartbeat(ctx, c, nil)
	})
	client, err := New(testConfig(url), func(ctx context.Context, ticks []domain.Tick) error {
		_, err := e.Submit(ctx, ticks)
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, client)
	eventually(t, func() bool { return client.Stats().Submitted == 1 })
	stopClient(t, cancel, done)
	alerts, err := e.UserAlerts(t.Context(), "a", time.Time{})
	if err != nil || len(alerts) != 1 {
		t.Fatal(alerts, err)
	}
	receipt := client.Stats().LastPriceAt
	a := alerts[0]
	if a.TriggeredAt != receipt.Format(time.RFC3339Nano) || a.DetectedAt.Before(receipt) {
		t.Fatalf("receipt %s, alert %+v", receipt, a)
	}
	t.Logf("WebSocket receipt to detection: %s", a.DetectedAt.Sub(receipt))
}
