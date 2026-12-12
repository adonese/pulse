// Package httpapi exposes the public trader API, authenticated operator API and embedded dashboards.
package httpapi

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
	"github.com/gin-gonic/gin"
)

//go:embed web/*
var assets embed.FS

const requestTimeout = 10 * time.Second

type Metric func(name, kind string, value any)

type Config struct {
	Token        string
	Backtest     BacktestFunc
	Warmup       WarmupFunc
	Status       func() any
	ExtraMetrics func(Metric)
	Ready        func() error
	Shutdown     context.Context
}

type Server struct {
	engine                                     *engine.Engine
	cfg                                        Config
	log                                        *slog.Logger
	tokenHash                                  [32]byte
	streams                                    chan struct{}
	httpRequests, httpRejected, ingestRequests atomic.Uint64
	ingestNanos                                atomic.Uint64
}

func New(e *engine.Engine, cfg Config, log *slog.Logger) http.Handler {
	if cfg.Shutdown == nil {
		cfg.Shutdown = context.Background()
	}
	if log == nil {
		log = slog.Default()
	}
	s := &Server{
		engine: e, cfg: cfg, log: log,
		tokenHash: sha256.Sum256([]byte(cfg.Token)),
		streams:   make(chan struct{}, 16),
	}
	router := gin.New()
	router.HandleMethodNotAllowed = true
	router.RedirectTrailingSlash = false
	router.UseEscapedPath = true
	router.UnescapePathValues = false
	_ = router.SetTrustedProxies(nil)
	router.Use(headers, s.recoverPanic, decodeParams)
	router.NoRoute(func(c *gin.Context) { problem(c.Writer, 404, "route not found") })
	router.NoMethod(func(c *gin.Context) { problem(c.Writer, 405, "method not allowed") })

	read := []string{http.MethodGet, http.MethodHead}
	router.Match(read, "/livez", func(c *gin.Context) { writeJSON(c.Writer, 200, map[string]bool{"alive": true}) })
	router.Match(read, "/readyz", s.ready)

	// A backtest waiting for REST credits must leave room for ticks and alert reads.
	quick := s.limit(32, 0, requestTimeout)
	create := s.limit(32, 0, 115*time.Second)
	history := s.limit(32, 256, 115*time.Second)
	users := router.Group("/users/:user", validateIDs)
	users.POST("/rules", create, s.create)
	users.Match(read, "/rules", quick, s.list)
	users.DELETE("/rules/:id", quick, s.remove)
	users.Match(read, "/alerts", quick, s.userAlerts)
	users.Match(read, "/rules/:id/backtest", history, s.backtest)
	router.POST("/eval/ticks", quick, s.eval)

	operator := router.Group("/v1", s.auth)
	operator.Match(read, "/status", quick, s.status)
	operator.Match(read, "/quotes", quick, s.quotes)
	operator.Match(read, "/rules", quick, s.rules)
	operator.PUT("/rules/:id", quick, s.putRule)
	operator.DELETE("/rules/:id", quick, s.deleteRule)
	operator.POST("/ticks", quick, s.ticks)
	operator.Match(read, "/alerts", quick, s.alerts)
	operator.Match(read, "/deliveries", quick, s.deliveries)
	operator.Match(read, "/events", s.events)
	router.Match(read, "/metrics", s.auth, quick, s.metrics)

	files, _ := fs.Sub(assets, "web")
	static := gin.WrapH(http.FileServerFS(files))
	router.Match(read, "/", static)
	entries, _ := fs.ReadDir(files, ".")
	for _, file := range entries {
		router.Match(read, "/"+file.Name(), static)
	}
	return router
}

func (s *Server) ready(c *gin.Context) {
	w, r := c.Writer, c.Request
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	err := s.engine.Ping(ctx)
	if err == nil && s.cfg.Ready != nil {
		err = s.cfg.Ready()
	}
	if err != nil {
		writeJSON(w, 503, map[string]bool{"ready": false})
		return
	}
	writeJSON(w, 200, map[string]bool{"ready": true})
}

func (s *Server) status(c *gin.Context) {
	w := c.Writer
	if s.cfg.Status != nil {
		writeJSON(w, 200, s.cfg.Status())
		return
	}
	writeJSON(w, 200, map[string]any{"engine": s.engine.Stats()})
}

func (s *Server) quotes(c *gin.Context) {
	w, r := c.Writer, c.Request
	v, e := s.engine.Snapshot(r.Context())
	if e != nil {
		s.fail(w, e)
		return
	}
	writeJSON(w, 200, map[string]any{"quotes": v})
}

func (s *Server) rules(c *gin.Context) {
	w, r := c.Writer, c.Request
	_, limit, err := pagination(r)
	if err != nil {
		writeError(w, 400, "invalid_cursor", err.Error())
		return
	}
	after := r.URL.Query().Get("after_id")
	rules, err := s.engine.RulesPage(r.Context(), after, limit+1)
	if err != nil {
		s.fail(w, err)
		return
	}
	hasMore := len(rules) > limit
	if hasMore {
		rules = rules[:limit]
	}
	next := after
	if len(rules) > 0 {
		next = rules[len(rules)-1].ID
	}
	writeJSON(w, 200, map[string]any{
		"rules": rules, "next_after_id": next, "total": s.engine.Stats().Rules, "has_more": hasMore,
	})
}

func (s *Server) putRule(c *gin.Context) {
	w, r := c.Writer, c.Request
	var v domain.Rule
	if !decode(w, r, &v) {
		return
	}
	id := c.Param("id")
	if v.ID != "" && v.ID != id {
		writeError(w, 400, "invalid_request", "body id must match URL id")
		return
	}
	v.ID = id
	out, e := s.engine.PutRule(r.Context(), v)
	if e != nil {
		s.fail(w, e)
		return
	}
	writeJSON(w, 200, out)
}

func (s *Server) deleteRule(c *gin.Context) {
	w, r := c.Writer, c.Request
	if e := s.engine.DeleteRule(r.Context(), c.Param("id")); e != nil {
		s.fail(w, e)
		return
	}
	w.WriteHeader(204)
}

func (s *Server) ticks(c *gin.Context) {
	w, r := c.Writer, c.Request
	var body struct {
		Ticks []domain.Tick `json:"ticks"`
	}
	if !decode(w, r, &body) {
		return
	}
	start := time.Now()
	result, e := s.engine.Submit(r.Context(), body.Ticks)
	s.ingestRequests.Add(1)
	s.ingestNanos.Add(uint64(time.Since(start)))
	if e != nil {
		s.fail(w, e)
		return
	}
	writeJSON(w, 200, result)
}

func (s *Server) alerts(c *gin.Context) {
	w, r := c.Writer, c.Request
	after, limit, err := pagination(r)
	if err != nil {
		writeError(w, 400, "invalid_cursor", err.Error())
		return
	}
	v, e := s.engine.Alerts(r.Context(), after, limit)
	if e != nil {
		s.fail(w, e)
		return
	}
	next := after
	if len(v) > 0 {
		next = v[len(v)-1].Cursor
	}
	writeJSON(w, 200, map[string]any{"alerts": v, "next_cursor": next})
}

func (s *Server) deliveries(c *gin.Context) {
	w, r := c.Writer, c.Request
	after, limit, err := pagination(r)
	if err != nil {
		writeError(w, 400, "invalid_cursor", err.Error())
		return
	}
	v, err := s.engine.Deliveries(r.Context(), after, limit)
	if err != nil {
		s.fail(w, err)
		return
	}
	next := after
	if len(v) > 0 {
		next = v[len(v)-1].Alert.Cursor
	}
	writeJSON(w, 200, map[string]any{"deliveries": v, "next_cursor": next})
}

func (s *Server) events(c *gin.Context) {
	w, r := c.Writer, c.Request
	after, _, err := pagination(r)
	if err != nil {
		writeError(w, 400, "invalid_cursor", err.Error())
		return
	}
	if id := r.Header.Get("Last-Event-ID"); id != "" {
		after, err = strconv.ParseUint(id, 10, 64)
		if err != nil {
			writeError(w, 400, "invalid_cursor", "Last-Event-ID must be an unsigned integer")
			return
		}
	}
	if after > s.engine.Stats().LastCursor {
		writeError(w, 400, "future_cursor", "cursor is ahead of this database; verify the data volume")
		return
	}
	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		w.Header().Set("Retry-After", "1")
		writeError(w, 503, "busy", "stream limit reached")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	if r.Method == http.MethodHead {
		return
	}
	control := http.NewResponseController(w)
	flush := func() error { _ = control.SetWriteDeadline(time.Now().Add(10 * time.Second)); return control.Flush() }
	if _, err = io.WriteString(w, ": connected\nretry: 1000\n\n"); err != nil {
		return
	}
	if flush() != nil {
		return
	}
	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		items, e := s.engine.Alerts(ctx, after, 500)
		cancel()
		if e != nil {
			return
		}
		for _, a := range items {
			b, e := json.Marshal(a)
			if e != nil {
				return
			}
			_ = control.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, e = fmt.Fprintf(w, "id: %d\nevent: alert\ndata: %s\n\n", a.Cursor, b); e != nil {
				return
			}
			after = a.Cursor
		}
		if len(items) > 0 && flush() != nil {
			return
		}
		if len(items) == 500 {
			continue
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.cfg.Shutdown.Done():
			return
		case <-poll.C:
		case <-heartbeat.C:
			_ = control.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, e = io.WriteString(w, ": heartbeat\n\n"); e != nil {
				return
			}
			if flush() != nil {
				return
			}
		}
	}
}

func (s *Server) metrics(c *gin.Context) {
	w := c.Writer
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	st := s.engine.Stats()
	metric := func(name, kind string, value any) {
		_, _ = fmt.Fprintf(w, "# TYPE %s %s\n%s %v\n", name, kind, name, value)
	}
	metric("pulse_received_ticks_total", "counter", st.ReceivedTicks)
	metric("pulse_accepted_ticks_total", "counter", st.AcceptedTicks)
	metric("pulse_duplicate_ticks_total", "counter", st.DuplicateTicks)
	metric("pulse_stale_ticks_total", "counter", st.StaleTicks)
	metric("pulse_alerts_created_total", "counter", st.AlertsCreated)
	metric("pulse_committed_batches_total", "counter", st.BatchesCommitted)
	metric("pulse_rejected_batches_total", "counter", st.RejectedBatches)
	metric("pulse_queue_depth", "gauge", st.QueueDepth)
	metric("pulse_queue_capacity", "gauge", st.QueueCapacity)
	metric("pulse_rules", "gauge", st.Rules)
	metric("pulse_instruments", "gauge", st.Instruments)
	metric("pulse_history_points", "gauge", st.HistoryPoints)
	metric("pulse_rule_states", "gauge", st.RuleStates)
	metric("pulse_last_alert_cursor", "gauge", st.LastCursor)
	metric("pulse_outbox_pending", "gauge", st.PendingDeliveries)
	metric("pulse_outbox_dead", "gauge", st.DeadDeliveries)
	metric("pulse_commit_seconds_total", "counter", st.CommitDurationSecondsTotal)
	metric("pulse_commit_seconds_max", "gauge", st.CommitDurationSecondsMax)
	metric("pulse_http_requests_total", "counter", s.httpRequests.Load())
	metric("pulse_http_overload_total", "counter", s.httpRejected.Load())
	metric("pulse_ingest_requests_total", "counter", s.ingestRequests.Load())
	metric("pulse_ingest_seconds_total", "counter", float64(s.ingestNanos.Load())/1e9)
	metric("pulse_sse_clients", "gauge", len(s.streams))
	if s.cfg.ExtraMetrics != nil {
		s.cfg.ExtraMetrics(metric)
	}
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, engine.ErrOutcomeUnknown):
		w.Header().Set("Retry-After", "1")
		writeError(w, 503, "outcome_unknown", "request timed out; admitted work may have committed; retry the same rule or tick IDs")
	case errors.Is(err, engine.ErrBatchSize):
		writeError(w, 400, "invalid_batch", err.Error())
	case errors.Is(err, engine.ErrValidation):
		writeError(w, 400, "invalid_request", err.Error())
	case errors.Is(err, engine.ErrConflict):
		writeError(w, 409, "conflict", err.Error())
	case errors.Is(err, engine.ErrNotFound):
		writeError(w, 404, "not_found", err.Error())
	case errors.Is(err, engine.ErrCapacity):
		writeError(w, 422, "capacity", err.Error())
	case errors.Is(err, engine.ErrClosed):
		writeError(w, 503, "unavailable", "engine is closing")
	default:
		s.log.Error("API operation failed", "error", err)
		writeError(w, 500, "internal_error", "storage operation failed; retry with the same IDs")
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if mt := strings.Split(r.Header.Get("Content-Type"), ";")[0]; mt != "application/json" {
		writeError(w, 415, "content_type", "Content-Type must be application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, 413, "body_too_large", "request body exceeds 1 MiB")
		} else {
			writeError(w, 400, "invalid_json", err.Error())
		}
		return false
	}
	if err := d.Decode(&struct{}{}); err != io.EOF {
		writeError(w, 400, "invalid_json", "exactly one JSON value is required")
		return false
	}
	return true
}

func pagination(r *http.Request) (uint64, int, error) {
	var after uint64
	var err error
	if v := r.URL.Query().Get("after"); v != "" {
		after, err = strconv.ParseUint(v, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("after must be an unsigned integer")
		}
	}
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		limit, err = strconv.Atoi(v)
		if err != nil || limit < 1 || limit > 500 {
			return 0, 0, fmt.Errorf("limit must be between 1 and 500")
		}
	}
	return after, limit, nil
}

func writeError(w http.ResponseWriter, code int, kind, msg string) {
	writeJSON(w, code, map[string]string{"error": kind, "message": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
