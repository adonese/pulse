// Package feed batches Twelve Data price events for ordered submission.
package feed

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/coder/websocket"
)

const DefaultHeartbeat = 10 * time.Second
const DefaultReadTimeout = 90 * time.Second
const DefaultURL = "wss://ws.twelvedata.com/v1/quotes/price"

var (
	ErrRejected       = errors.New("invalid or conflicting feed batch")
	ErrCapacity       = errors.New("feed paused")
	ErrAuthorization  = errors.New("feed authorization was rejected")
	ErrAlreadyRunning = errors.New("feed client is already running")
)

// SubmitFunc must honor cancellation and tolerate retries with the same IDs.
// ErrRejected stops the feed. ErrCapacity may include a public diagnostic.
type SubmitFunc func(context.Context, []domain.Tick) error

type Config struct {
	ActiveSymbols     func(context.Context) ([]string, error)
	Changes           <-chan struct{}
	URL               string
	APIKey            string
	Symbols           []string
	BatchSize         int
	FlushInterval     time.Duration
	HeartbeatInterval time.Duration
	ReadTimeout       time.Duration
	MaxMessageBytes   int64
	ShutdownTimeout   time.Duration
	ReconnectMin      time.Duration
	ReconnectMax      time.Duration
	// Plaintext is permitted only for an explicitly enabled local test server.
	AllowInsecureLoopback bool
}

// Pending includes queued ticks and the batch awaiting acknowledgement.
// PossibleGaps counts unexpected disconnects.
type State struct {
	LastArrivalLagSeconds    float64   `json:"last_arrival_lag_seconds"`
	MaxArrivalLagSeconds     float64   `json:"max_arrival_lag_seconds"`
	LastCommitLagSeconds     float64   `json:"last_commit_lag_seconds"`
	MaxCommitLagSeconds      float64   `json:"max_commit_lag_seconds"`
	Running                  bool      `json:"running"`
	Connected                bool      `json:"connected"`
	Subscribed               bool      `json:"subscribed"`
	SubscribedSymbols        []string  `json:"subscribed_symbols"`
	LastMessageAt            time.Time `json:"last_message_at,omitempty"`
	LastPriceAt              time.Time `json:"last_price_at,omitempty"`
	LastSubmitAt             time.Time `json:"last_submit_at,omitempty"`
	LastError                string    `json:"last_error,omitempty"`
	LastSubmitError          string    `json:"last_submit_error,omitempty"`
	Connections              uint64    `json:"connections"`
	Reconnects               uint64    `json:"reconnects"`
	Received                 uint64    `json:"received"`
	Submitted                uint64    `json:"submitted"`
	SubmitErrors             uint64    `json:"submit_errors"`
	ParseErrors              uint64    `json:"parse_errors"`
	RejectedFrames           uint64    `json:"rejected_frames"`
	UnknownMessages          uint64    `json:"unknown_messages"`
	Heartbeats               uint64    `json:"heartbeats"`
	SubscriptionFailures     uint64    `json:"subscription_failures"`
	PossibleGaps             uint64    `json:"possible_gaps"`
	Pending                  uint64    `json:"pending"`
	UnacknowledgedOnShutdown uint64    `json:"unacknowledged_on_shutdown"`
}

type Client struct {
	desired  map[string]bool
	active   map[string]string
	cfg      Config
	submit   SubmitFunc
	logger   *slog.Logger
	client   *http.Client
	prefix   string
	sequence uint64
	mu       sync.RWMutex
	state    State
}

func New(cfg Config, submit SubmitFunc, logger *slog.Logger) (*Client, error) {
	if submit == nil {
		return nil, errors.New("feed submit function is required")
	}
	cfg.URL = cmp.Or(cfg.URL, DefaultURL)
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("feed URL must be an absolute WebSocket URL without userinfo or fragment")
	}
	if u.Scheme != "wss" {
		ip := net.ParseIP(u.Hostname())
		loopback := u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
		if u.Scheme != "ws" || !cfg.AllowInsecureLoopback || !loopback {
			return nil, errors.New("feed URL requires wss; plaintext ws requires explicit local-test configuration")
		}
	}
	if strings.TrimSpace(cfg.APIKey) == "" || strings.ContainsAny(cfg.APIKey, "\r\n") || len(cfg.APIKey) > 4096 {
		return nil, errors.New("feed API key is required and must be a valid header value")
	}
	for _, r := range cfg.APIKey {
		if r < 32 || r == 127 {
			return nil, errors.New("feed API key contains a prohibited header character")
		}
	}
	if u.Query().Has("apikey") {
		return nil, errors.New("supply the feed API key separately; URL apikey parameters are not accepted")
	}
	if len(cfg.Symbols) == 0 {
		return nil, errors.New("at least one feed symbol is required")
	}
	symbols := make([]string, 0, len(cfg.Symbols))
	seen := make(map[string]bool, len(cfg.Symbols))
	for _, symbol := range cfg.Symbols {
		symbol = strings.TrimSpace(symbol)
		if symbol == "" || strings.HasPrefix(strings.ToUpper(symbol), "EVAL:") || strings.ContainsAny(symbol, ",\r\n") || len(symbol) > 128 {
			return nil, errors.New("feed symbols must be nonempty individual tickers, at most 128 bytes")
		}
		for _, r := range symbol {
			if r < 32 || r > 126 || r == '"' || r == '\\' {
				return nil, errors.New("feed symbols must use printable ASCII without quotes or backslashes")
			}
		}
		if !seen[symbol] {
			seen[symbol] = true
			symbols = append(symbols, symbol)
		}
	}
	cfg.Symbols = symbols
	if len(strings.Join(symbols, ",")) > (1<<20)-128 {
		return nil, errors.New("feed subscription exceeds the provider's 1 MiB limit")
	}
	cfg.BatchSize = cmp.Or(cfg.BatchSize, 256)
	cfg.FlushInterval = cmp.Or(cfg.FlushInterval, 5*time.Millisecond)
	cfg.HeartbeatInterval = cmp.Or(cfg.HeartbeatInterval, DefaultHeartbeat)
	cfg.ReadTimeout = cmp.Or(cfg.ReadTimeout, DefaultReadTimeout)
	cfg.MaxMessageBytes = cmp.Or(cfg.MaxMessageBytes, 1<<20)
	cfg.ShutdownTimeout = cmp.Or(cfg.ShutdownTimeout, 5*time.Second)
	cfg.ReconnectMin = cmp.Or(cfg.ReconnectMin, time.Second)
	cfg.ReconnectMax = cmp.Or(cfg.ReconnectMax, 30*time.Second)
	if cfg.BatchSize < 1 || cfg.BatchSize > 4096 || cfg.FlushInterval < time.Microsecond ||
		cfg.HeartbeatInterval < time.Millisecond || cfg.ReadTimeout <= cfg.HeartbeatInterval ||
		cfg.MaxMessageBytes < 128 || cfg.MaxMessageBytes > 16<<20 || cfg.ShutdownTimeout < time.Millisecond ||
		cfg.ReconnectMin < time.Millisecond || cfg.ReconnectMax < cfg.ReconnectMin {
		return nil, errors.New("invalid feed batching, timeout, message-size, or reconnect configuration")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, errors.New("cannot generate feed ingestion session ID")
	}
	// In particular, never forward the API-key header to a redirect target.
	httpClient := &http.Client{
		Transport:     http.DefaultTransport.(*http.Transport).Clone(),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{
		cfg: cfg, submit: submit, logger: logger, client: httpClient,
		prefix: "td-" + hex.EncodeToString(random[:]),
		state:  State{SubscribedSymbols: []string{}},
	}, nil
}

func (c *Client) Stats() State {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := c.state
	s.SubscribedSymbols = append([]string{}, s.SubscribedSymbols...)
	return s
}

// Run retries transient transport failures until cancellation. Authentication
// rejection is terminal. Cancellation stops intake and gives already queued
// events ShutdownTimeout to commit before reporting unacknowledged work.
func (c *Client) Run(ctx context.Context) error {
	c.mu.Lock()
	if c.state.Running {
		c.mu.Unlock()
		return ErrAlreadyRunning
	}
	c.state.Running = true
	c.mu.Unlock()
	defer func() {
		c.client.CloseIdleConnections()
		c.mu.Lock()
		c.state.Running = false
		c.mu.Unlock()
	}()

	// Fixed upper bound: four queued batches, one assembling/submitting batch,
	// and at most one price frame held by the reader.
	queue := make(chan domain.Tick, c.cfg.BatchSize*4)
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	workerCtx, cancelWorker := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWorker()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		if err := c.consume(workerCtx, queue); err != nil {
			stop(err)
		}
	}()

	delay := c.cfg.ReconnectMin
	for ctx.Err() == nil {
		started := time.Now()
		prices, connected, err := c.session(ctx, queue)
		if ctx.Err() != nil {
			break
		}
		if errors.Is(err, ErrAuthorization) {
			c.noteError(ErrAuthorization.Error())
			stop(ErrAuthorization)
			break
		}
		c.mu.Lock()
		c.state.Reconnects++
		if connected {
			c.state.PossibleGaps++
		}
		c.mu.Unlock()
		// session returns sanitized errors because dial failures can contain the API key.
		if err != nil {
			c.noteError(err.Error())
		}
		if prices > 0 || time.Since(started) >= 30*time.Second {
			delay = c.cfg.ReconnectMin
		}
		if !wait(ctx, delay/2+randv2.N(delay/2+1)) {
			break
		}
		if delay < c.cfg.ReconnectMax/2 {
			delay *= 2
		} else {
			delay = c.cfg.ReconnectMax
		}
	}
	close(queue)
	timer := time.NewTimer(c.cfg.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-workerDone:
	case <-timer.C:
		cancelWorker()
		<-workerDone // SubmitFunc's contract requires it to honor context.
	}
	c.mu.Lock()
	if c.state.Pending > 0 {
		c.state.UnacknowledgedOnShutdown += c.state.Pending
		c.state.Pending = 0
		if c.state.LastSubmitError == "" {
			c.state.LastSubmitError = "feed stopped with unacknowledged ticks"
		}
	}
	c.mu.Unlock()
	return context.Cause(ctx)
}

func (c *Client) session(ctx context.Context, queue chan<- domain.Tick) (prices uint64, connected bool, result error) {
	dialCtx, cancelDial := context.WithTimeout(ctx, 10*time.Second)
	conn, response, err := websocket.Dial(dialCtx, c.cfg.URL, &websocket.DialOptions{
		HTTPClient:      c.client,
		HTTPHeader:      http.Header{"X-Td-Apikey": []string{c.cfg.APIKey}},
		CompressionMode: websocket.CompressionDisabled,
	})
	cancelDial()
	if err != nil {
		if response != nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return 0, false, ErrAuthorization
		}
		return 0, false, errors.New("feed connection failed")
	}
	connected = true
	conn.SetReadLimit(c.cfg.MaxMessageBytes)
	defer func() { _ = conn.CloseNow() }()
	c.mu.Lock()
	c.desired = nil
	c.active = nil
	c.state.Connected = true
	c.state.Subscribed = false
	c.state.SubscribedSymbols = []string{}
	c.state.Connections++
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.state.Connected = false
		c.state.Subscribed = false
		c.state.SubscribedSymbols = []string{}
		c.mu.Unlock()
	}()

	if err := c.syncSymbols(ctx, conn); err != nil {
		return 0, connected, err
	}
	sessionCtx, cancelSession := context.WithCancelCause(ctx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(c.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-c.cfg.Changes:
				// Coalesce bursts of edits so we send only the final symbol delta.
				if !wait(sessionCtx, 100*time.Millisecond) {
					return
				}
				if err := c.syncSymbols(sessionCtx, conn); err != nil {
					cancelSession(err)
					return
				}
			case <-ticker.C:
				writeCtx, cancel := context.WithTimeout(sessionCtx, 5*time.Second)
				err := conn.Write(writeCtx, websocket.MessageText, []byte(`{"action":"heartbeat"}`))
				cancel()
				if err != nil {
					c.mu.Lock()
					c.state.Connected = false
					c.state.Subscribed = false
					c.state.LastError = "feed heartbeat write failed"
					c.mu.Unlock()
					cancelSession(errors.New("feed heartbeat write failed"))
					return
				}
			}
		}
	}()
	defer func() {
		cancelSession(nil)
		<-heartbeatDone
	}()
	for {
		readCtx, cancelRead := context.WithTimeout(sessionCtx, c.cfg.ReadTimeout)
		messageType, data, err := conn.Read(readCtx)
		cancelRead()
		if err != nil {
			if err := context.Cause(sessionCtx); err != nil {
				return prices, connected, err
			}
			return prices, connected, errors.New("feed read failed or timed out, possible gap in prices")
		}
		received := time.Now()
		c.mu.Lock()
		c.state.LastMessageAt = received.UTC()
		c.mu.Unlock()
		if messageType != websocket.MessageText {
			c.reject("feed returned a non-text message")
			continue
		}
		var frame wireFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			c.reject("feed returned malformed JSON")
			continue
		}
		switch frame.Event {
		case "price":
			c.sequence++
			id := fmt.Sprintf("%s-%d", c.prefix, c.sequence)
			tick, err := normalizePrice(frame, id)
			if err != nil {
				c.reject("feed returned an invalid price event")
				continue
			}
			prices++
			tick.ReceivedAt = received
			c.mu.Lock()
			c.state.Received++
			c.state.Pending++
			c.state.LastPriceAt = received.UTC()
			c.state.LastArrivalLagSeconds = received.Sub(tick.Time).Seconds()
			c.state.MaxArrivalLagSeconds = max(c.state.MaxArrivalLagSeconds, c.state.LastArrivalLagSeconds)
			c.mu.Unlock()
			select {
			case queue <- tick:
			case <-ctx.Done():
				c.mu.Lock()
				c.state.Pending--
				c.state.UnacknowledgedOnShutdown++
				c.mu.Unlock()
				return prices, connected, ctx.Err()
			}
		case "unsubscribe-status":
			continue
		case "subscribe-status":
			c.subscriptionStatus(frame)
		case "heartbeat":
			c.mu.Lock()
			c.state.Heartbeats++
			c.mu.Unlock()
		case "error":
			if frame.Code == 401 || frame.Code == 403 {
				return prices, connected, ErrAuthorization
			}
			return prices, connected, errors.New("feed provider returned an error event")
		case "":
			if frame.Code == 401 || frame.Code == 403 {
				return prices, connected, ErrAuthorization
			}
			c.reject("feed event type is missing")
		default:
			c.mu.Lock()
			c.state.UnknownMessages++
			c.mu.Unlock()
		}
	}
}

type wireFrame struct {
	Event     string          `json:"event"`
	Symbol    string          `json:"symbol"`
	Exchange  string          `json:"exchange"`
	Timestamp json.RawMessage `json:"timestamp"`
	Price     json.RawMessage `json:"price"`
	Status    string          `json:"status"`
	Success   json.RawMessage `json:"success"`
	Fails     json.RawMessage `json:"fails"`
	Code      int             `json:"code"`
}

func normalizePrice(frame wireFrame, id string) (domain.Tick, error) {
	if strings.TrimSpace(frame.Symbol) == "" || strings.Contains(frame.Symbol, "@") || strings.Contains(frame.Exchange, "@") {
		return domain.Tick{}, errors.New("price event must have an unambiguous symbol and exchange")
	}
	var price domain.Decimal
	if json.Unmarshal(frame.Price, &price) != nil || price <= 0 {
		return domain.Tick{}, errors.New("price must be a positive fixed-point decimal")
	}
	var timestamp *int64
	if json.Unmarshal(frame.Timestamp, &timestamp) != nil || timestamp == nil || *timestamp < 0 || *timestamp > 253402300799 {
		return domain.Tick{}, errors.New("timestamp must be integer Unix seconds in years 1970 through 9999")
	}
	instrument := instrumentKey(frame.Symbol, frame.Exchange)
	if strings.HasPrefix(instrument, "EVAL:") {
		return domain.Tick{}, errors.New("reserved symbol")
	}
	tick := domain.Tick{
		ID: id, Source: "twelvedata", Instrument: instrument,
		Price: price, Time: time.Unix(*timestamp, 0).UTC(),
	}
	// The local counter identifies arrivals. Only an upstream sequence could detect gaps.
	if err := tick.Validate(); err != nil {
		return domain.Tick{}, errors.New("price event has an unsupported instrument or timestamp")
	}
	return tick, nil
}

func instrumentKey(symbol, exchange string) string {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if exchange = strings.TrimSpace(exchange); exchange != "" {
		key += "@" + strings.ToUpper(exchange)
	}
	return key
}

func (c *Client) syncSymbols(ctx context.Context, conn *websocket.Conn) error {
	desired := map[string]bool{}
	for _, name := range c.cfg.Symbols {
		desired[strings.ToUpper(name)] = true
	}
	if c.cfg.ActiveSymbols != nil {
		active, err := c.cfg.ActiveSymbols(ctx)
		if err != nil {
			return errors.New("cannot read active symbols")
		}
		for _, name := range active {
			if !strings.HasPrefix(name, "EVAL:") {
				desired[name] = true
			}
		}
	}
	c.mu.Lock()
	if maps.Equal(desired, c.desired) {
		c.mu.Unlock()
		return nil
	}
	var add, remove []string
	if c.active == nil {
		c.active = map[string]string{}
	}
	for name := range c.desired {
		if !desired[name] {
			remove = append(remove, name)
			delete(c.active, name)
		}
	}
	for name := range desired {
		if !c.desired[name] {
			add = append(add, name)
		}
	}
	c.desired = desired
	c.state.Subscribed = len(c.active) == len(desired)
	c.state.SubscribedSymbols = slices.Sorted(maps.Values(c.active))
	c.mu.Unlock()
	send := func(action string, names []string) error {
		if len(names) == 0 {
			return nil
		}
		slices.Sort(names)
		request, _ := json.Marshal(map[string]any{"action": action, "params": map[string]string{"symbols": strings.Join(names, ",")}})
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := conn.Write(writeCtx, websocket.MessageText, request); err != nil {
			return errors.New("feed subscription write failed")
		}
		return nil
	}
	if err := send("unsubscribe", remove); err != nil {
		return err
	}
	return send("subscribe", add)
}

func (c *Client) subscriptionStatus(frame wireFrame) {
	type item struct {
		Symbol   string `json:"symbol"`
		Exchange string `json:"exchange"`
	}
	reject := func(reason string) {
		c.mu.Lock()
		c.state.Subscribed = false
		c.state.SubscribedSymbols = []string{}
		c.mu.Unlock()
		c.reject(reason)
	}
	var successes, failures []item
	if (frame.Status != "ok" && frame.Status != "warning" && frame.Status != "error" && frame.Status != "failed") ||
		len(frame.Success) == 0 || len(frame.Fails) == 0 ||
		json.Unmarshal(frame.Success, &successes) != nil || json.Unmarshal(frame.Fails, &failures) != nil {
		reject("feed returned a malformed subscription acknowledgement")
		return
	}
	for _, success := range successes {
		if strings.TrimSpace(success.Symbol) == "" {
			reject("feed subscription acknowledgement contains an empty symbol")
			return
		}
	}
	c.mu.Lock()
	if c.desired == nil {
		c.desired = make(map[string]bool)
		for _, symbol := range c.cfg.Symbols {
			c.desired[strings.ToUpper(symbol)] = true
		}
	}
	if c.active == nil {
		c.active = map[string]string{}
	}
	for _, success := range successes {
		symbol := strings.ToUpper(strings.TrimSpace(success.Symbol))
		qualified := symbol + ":" + strings.ToUpper(strings.TrimSpace(success.Exchange))
		if c.desired[qualified] {
			symbol = qualified
		}
		if c.desired[symbol] {
			c.active[symbol] = instrumentKey(success.Symbol, success.Exchange)
		}
	}
	complete := frame.Status == "ok" && len(failures) == 0 && len(c.active) == len(c.desired)
	c.state.Subscribed = complete
	c.state.SubscribedSymbols = slices.Sorted(maps.Values(c.active))
	if !complete {
		c.state.SubscriptionFailures += uint64(max(1, len(failures)))
		c.state.LastError = "feed subscriptions are incomplete or were rejected"
	} else {
		c.state.LastError = ""
	}
	c.mu.Unlock()
	if !complete {
		c.logger.Warn("feed subscriptions incomplete", "success_count", len(successes), "failure_count", len(failures))
	}
}

func (c *Client) consume(ctx context.Context, queue <-chan domain.Tick) error {
	var oldest time.Time
	batch := make([]domain.Tick, 0, c.cfg.BatchSize)
	timer := time.NewTimer(c.cfg.FlushInterval)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item, ok := <-queue:
			if !ok {
				if len(batch) == 0 {
					return nil
				}
				return c.submitBatch(ctx, batch, oldest)
			}
			batch = append(batch, item)
			if len(batch) == 1 {
				oldest = item.ReceivedAt
				timer.Reset(c.cfg.FlushInterval)
			}
			if len(batch) < cap(batch) {
				continue
			}
			timer.Stop()
		case <-timer.C:
		}
		if err := c.submitBatch(ctx, batch, oldest); err != nil {
			return err
		}
		batch = batch[:0]
	}
}

func (c *Client) submitBatch(ctx context.Context, batch []domain.Tick, oldest time.Time) error {
	delay := 25 * time.Millisecond
	for ctx.Err() == nil {
		err := c.submit(ctx, batch)
		c.mu.Lock()
		if err == nil {
			c.state.Submitted += uint64(len(batch))
			c.state.Pending -= uint64(len(batch))
			now := time.Now()
			c.state.LastSubmitAt = now.UTC()
			c.state.LastCommitLagSeconds = now.Sub(oldest).Seconds()
			c.state.MaxCommitLagSeconds = max(c.state.MaxCommitLagSeconds, c.state.LastCommitLagSeconds)
			c.state.LastSubmitError = ""
			c.mu.Unlock()
			return nil
		}
		c.state.SubmitErrors++
		switch {
		case errors.Is(err, ErrRejected):
			c.state.LastSubmitError = ErrRejected.Error()
			c.mu.Unlock()
			return ErrRejected
		case errors.Is(err, ErrCapacity):
			// An operator can release capacity by deleting a rule. Hold the
			// original IDs and order instead of dropping uncommitted prices.
			c.state.LastSubmitError = err.Error()
			delay = time.Second
		default:
			c.state.LastSubmitError = "unacknowledged batch, retrying"
		}
		c.mu.Unlock()
		if !wait(ctx, delay) {
			return ctx.Err()
		}
		delay = min(delay*2, time.Second)
	}
	return ctx.Err()
}

func (c *Client) reject(reason string) {
	c.mu.Lock()
	c.state.ParseErrors++
	c.state.RejectedFrames++
	c.state.LastError = reason
	c.mu.Unlock()
}

func (c *Client) noteError(reason string) {
	c.mu.Lock()
	c.state.LastError = reason
	c.mu.Unlock()
	c.logger.Warn(reason)
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
