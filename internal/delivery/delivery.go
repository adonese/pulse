// Package delivery posts committed alerts to a single webhook.
package delivery

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

const MinSecretBytes = 24

// Only one dispatcher can use a Store at a time.
type Store interface {
	Pending(context.Context, int) ([]domain.OutboxItem, error)
	MarkDelivery(context.Context, string, domain.DeliveryUpdate) error
}

// Config controls one fixed webhook destination. No alert can choose a URL.
type Config struct {
	URL          string
	Secret       string
	AllowedHosts []string
	// AllowPrivate permits loopback and RFC1918/ULA destinations. Plain HTTP is
	// still permitted only to loopback; other destinations always require TLS.
	// Link-local, multicast, unspecified and reserved addresses remain blocked.
	AllowPrivate bool
	MaxAttempts  int
	PollInterval time.Duration
	Timeout      time.Duration
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
}

// Stats resets on restart. The outbox stores delivery state.
type Stats struct {
	Enabled       bool      `json:"enabled"`
	Attempts      uint64    `json:"attempts"`
	Delivered     uint64    `json:"delivered"`
	Retried       uint64    `json:"retried"`
	Dead          uint64    `json:"dead"`
	StoreErrors   uint64    `json:"store_errors"`
	InFlight      bool      `json:"in_flight"`
	LastAttemptAt time.Time `json:"last_attempt_at,omitempty"`
	LastSuccessAt time.Time `json:"last_success_at,omitempty"`
	LastError     string    `json:"last_error,omitempty"`
}

// Worker sends one request at a time.
type Worker struct {
	cfg       Config
	store     Store
	logger    *slog.Logger
	client    *http.Client
	transport *http.Transport
	running   atomic.Bool
	mu        sync.Mutex
	stats     Stats
}

// New configures a single destination. An empty URL disables dispatch.
func New(cfg Config, store Store, logger *slog.Logger) (*Worker, error) {
	if logger == nil {
		logger = slog.Default()
	}
	w := &Worker{cfg: cfg, store: store, logger: logger}
	if strings.TrimSpace(cfg.URL) == "" {
		return w, nil
	}
	if store == nil {
		return nil, errors.New("webhook delivery requires an outbox store")
	}
	if len(cfg.Secret) < MinSecretBytes {
		return nil, fmt.Errorf("webhook signing secret must contain at least %d bytes", MinSecretBytes)
	}
	if len(cfg.URL) > 4096 {
		return nil, errors.New("webhook URL is too long")
	}
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Hostname() == "" || u.Opaque != "" {
		return nil, errors.New("invalid webhook URL")
	}
	if u.User != nil || u.Fragment != "" {
		return nil, errors.New("webhook URL must not contain user information or a fragment")
	}
	if u.Scheme != "https" && (u.Scheme != "http" || !cfg.AllowPrivate) {
		return nil, errors.New("webhook must use HTTPS (explicit local demos may use loopback HTTP)")
	}
	host := canonicalHost(u.Hostname())
	if len(cfg.AllowedHosts) > 0 {
		allowed := false
		for _, entry := range cfg.AllowedHosts {
			if strings.ContainsAny(entry, "/@* ") || strings.TrimSpace(entry) == "" {
				return nil, errors.New("webhook allowed hosts must be exact hostnames or IP addresses")
			}
			if canonicalHost(entry) == host {
				allowed = true
			}
		}
		if !allowed {
			return nil, errors.New("webhook hostname is not allowed")
		}
	}
	if ip := parseLiteral(host); ip.IsValid() {
		if err := permittedIP(ip, cfg.AllowPrivate, u.Scheme == "http"); err != nil {
			return nil, err
		}
	}
	if cfg.MaxAttempts < 0 || cfg.MaxAttempts > 1000 {
		return nil, errors.New("webhook max attempts must be between 1 and 1000, or zero for the default")
	}
	if cfg.PollInterval < 0 || cfg.Timeout < 0 || cfg.BaseBackoff < 0 || cfg.MaxBackoff < 0 {
		return nil, errors.New("webhook durations must not be negative")
	}
	cfg.MaxAttempts = cmp.Or(cfg.MaxAttempts, 12)
	cfg.PollInterval = cmp.Or(cfg.PollInterval, 250*time.Millisecond)
	cfg.Timeout = cmp.Or(cfg.Timeout, 5*time.Second)
	cfg.BaseBackoff = cmp.Or(cfg.BaseBackoff, time.Second)
	cfg.MaxBackoff = cmp.Or(cfg.MaxBackoff, time.Minute)
	if cfg.BaseBackoff > cfg.MaxBackoff {
		return nil, errors.New("webhook base backoff exceeds maximum backoff")
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	} else if p, e := strconv.Atoi(port); e != nil || p < 1 || p > 65535 {
		return nil, errors.New("invalid webhook port")
	}
	safe := newSafeDialer(host, port, cfg.AllowPrivate, u.Scheme == "http", cfg.Timeout)
	transport := &http.Transport{
		// A proxy would bypass destination checks in the dialer.
		Proxy:                 nil,
		DialContext:           safe.dialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:   cfg.Timeout,
		ResponseHeaderTimeout: cfg.Timeout,
		MaxIdleConns:          1,
		MaxIdleConnsPerHost:   1,
		IdleConnTimeout:       30 * time.Second,
		DisableCompression:    true,
	}
	w.cfg, w.transport = cfg, transport
	w.client = &http.Client{
		Transport: transport,
		Timeout:   cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	w.stats.Enabled = true
	return w, nil
}

func (w *Worker) Stats() Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

// Run processes pending alerts until cancellation. Only one worker may run per store.
func (w *Worker) Run(ctx context.Context) error {
	if !w.stats.Enabled {
		return nil
	}
	if !w.running.CompareAndSwap(false, true) {
		return errors.New("webhook dispatcher is already running")
	}
	defer w.running.Store(false)
	defer w.transport.CloseIdleConnections()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		items, err := w.store.Pending(ctx, 32)
		if err != nil || len(items) == 0 {
			if err != nil && ctx.Err() == nil {
				w.storeError("outbox read failed")
			}
			if err := wait(ctx, w.cfg.PollInterval); err != nil {
				return err
			}
			continue
		}
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			update := w.attempt(ctx, item)
			// A cancelled attempt stays pending with the same idempotency key.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Retry the acknowledgement here to avoid sending the request again.
			for {
				if err := w.store.MarkDelivery(ctx, item.Alert.ID, update); err == nil {
					break
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				w.storeError("outbox acknowledgement write failed")
				if err := wait(ctx, w.cfg.PollInterval); err != nil {
					return err
				}
			}
			w.mu.Lock()
			switch {
			case update.Delivered:
				w.stats.Delivered++
				w.stats.LastSuccessAt = time.Now().UTC()
				w.stats.LastError = ""
			case update.Dead:
				w.stats.Dead++
				w.stats.LastError = update.LastError
			default:
				w.stats.Retried++
				w.stats.LastError = update.LastError
			}
			w.mu.Unlock()
			if update.Dead {
				w.logger.Warn("webhook alert moved to dead letter", "alert_id", item.Alert.ID, "attempts", update.Attempts, "reason", update.LastError)
			}
		}
	}
}

func (w *Worker) storeError(message string) {
	w.mu.Lock()
	w.stats.StoreErrors++
	w.stats.LastError = message
	w.mu.Unlock()
	w.logger.Warn(message)
}

func (w *Worker) attempt(ctx context.Context, item domain.OutboxItem) domain.DeliveryUpdate {
	now := time.Now().UTC()
	update := domain.DeliveryUpdate{Attempts: item.Attempts + 1}
	body, err := json.Marshal(item.Alert)
	if err != nil {
		update.Dead, update.LastError = true, "invalid alert payload"
		return update
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cfg.URL, bytes.NewReader(body))
	if err != nil {
		update.Dead, update.LastError = true, "invalid webhook request"
		return update
	}
	timestamp := strconv.FormatInt(now.Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "pulse-alert-engine/1")
	req.Header.Set("Idempotency-Key", item.Alert.ID)
	req.Header.Set("X-Alert-ID", item.Alert.ID)
	req.Header.Set("X-Pulse-Timestamp", timestamp)
	req.Header.Set("X-Pulse-Signature", Signature(w.cfg.Secret, timestamp, body))
	w.mu.Lock()
	w.stats.Attempts++
	w.stats.InFlight = true
	w.stats.LastAttemptAt = now
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.stats.InFlight = false
		w.mu.Unlock()
	}()
	resp, err := w.client.Do(req)
	var retryAfter string
	var retryable bool
	if err != nil {
		// Transport errors may include credentials from the URL.
		update.LastError = "webhook transport error"
		if errors.Is(err, context.DeadlineExceeded) {
			update.LastError = "webhook request timed out"
		}
		retryable = true
	} else {
		retryAfter = resp.Header.Get("Retry-After")
		// Drain small responses so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			update.Delivered = true
			return update
		}
		update.LastError = fmt.Sprintf("webhook HTTP %d", resp.StatusCode)
		code := resp.StatusCode
		retryable = code >= 500 || code == http.StatusRequestTimeout ||
			code == http.StatusTooEarly || code == http.StatusTooManyRequests
	}
	if !retryable || update.Attempts >= w.cfg.MaxAttempts {
		update.Dead = true
		return update
	}
	now = time.Now().UTC()
	delay := retryDelay(update.Attempts, retryAfter, now, w.cfg.BaseBackoff, w.cfg.MaxBackoff, rand.Float64())
	update.NextAttemptAt = now.Add(delay)
	return update
}

// Signature signs the Unix timestamp, a period and the raw request body.
func Signature(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte{'.'})
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func retryDelay(attempt int, header string, now time.Time, base, max time.Duration, random float64) time.Duration {
	delay := base
	for n := 1; n < attempt && delay < max; n++ {
		if delay > max/2 {
			delay = max
			break
		}
		delay *= 2
	}
	// Equal jitter: bounded [delay/2, delay], including at the backoff cap.
	if random < 0 || random > 1 {
		random = 0.5
	}
	delay = time.Duration(float64(delay) * (0.5 + 0.5*random))
	if seconds, err := strconv.ParseInt(strings.TrimSpace(header), 10, 64); err == nil && seconds >= 0 {
		var requested time.Duration
		if seconds > int64(max/time.Second) {
			requested = max
		} else {
			requested = time.Duration(seconds) * time.Second
		}
		if requested > delay {
			delay = requested
		}
	} else if date, err := http.ParseTime(header); err == nil {
		if requested := date.Sub(now); requested > delay {
			delay = requested
		}
	}
	if delay > max {
		delay = max
	}
	return delay
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
