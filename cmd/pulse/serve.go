package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/adonese/pulse/internal/config"
	"github.com/adonese/pulse/internal/delivery"
	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
	"github.com/adonese/pulse/internal/feed"
	"github.com/adonese/pulse/internal/httpapi"
	"github.com/adonese/pulse/internal/market"
)

func run(parent context.Context, cfg config.Config, logger *slog.Logger) error {
	e, err := engine.Open(cfg.DataPath, cfg.Engine)
	if err != nil {
		return fmt.Errorf("open engine: %w", err)
	}
	defer func() { _ = e.Close() }()
	ctx, fail := context.WithCancelCause(parent)
	defer fail(nil)
	worker, err := delivery.New(cfg.Webhook, e, logger)
	if err != nil {
		return err
	}
	var upstream *feed.Client
	if cfg.FeedMode == "twelve" {
		cfg.Twelve.ActiveSymbols = e.Symbols
		cfg.Twelve.Changes = e.Changes()
		upstream, err = feed.New(cfg.Twelve, func(ctx context.Context, ticks []domain.Tick) error {
			return submitFeed(ctx, e, ticks)
		}, logger)
		if err != nil {
			return err
		}
	}
	started := time.Now()
	status := func() any {
		var fs any
		if upstream != nil {
			fs = upstream.Stats()
		}
		var dbBytes int64
		if info, err := os.Stat(cfg.DataPath); err == nil {
			dbBytes = info.Size()
		}
		return map[string]any{
			"version": version, "mode": cfg.FeedMode, "uptime_seconds": time.Since(started).Seconds(),
			"evaluation_enabled": true,
			"engine":             e.Stats(), "feed": fs, "delivery": worker.Stats(), "database_bytes": dbBytes,
		}
	}
	extraMetrics := func(metric httpapi.Metric) {
		flag := func(v bool) int {
			if v {
				return 1
			}
			return 0
		}
		if upstream != nil {
			st := upstream.Stats()
			metric("pulse_feed_connected", "gauge", flag(st.Connected))
			metric("pulse_feed_subscribed", "gauge", flag(st.Subscribed))
			metric("pulse_feed_received_total", "counter", st.Received)
			metric("pulse_feed_submitted_total", "counter", st.Submitted)
			metric("pulse_feed_possible_gaps_total", "counter", st.PossibleGaps)
			metric("pulse_feed_parse_errors_total", "counter", st.ParseErrors)
			metric("pulse_feed_pending", "gauge", st.Pending)
			metric("pulse_feed_arrival_lag_seconds", "gauge", st.LastArrivalLagSeconds)
			metric("pulse_feed_arrival_lag_seconds_max", "gauge", st.MaxArrivalLagSeconds)
			metric("pulse_feed_commit_lag_seconds", "gauge", st.LastCommitLagSeconds)
			metric("pulse_feed_commit_lag_seconds_max", "gauge", st.MaxCommitLagSeconds)
			metric("pulse_feed_submit_errors_total", "counter", st.SubmitErrors)
			if !st.LastPriceAt.IsZero() {
				metric("pulse_feed_last_price_age_seconds", "gauge", time.Since(st.LastPriceAt).Seconds())
			}
		}
		ds := worker.Stats()
		metric("pulse_delivery_attempts_total", "counter", ds.Attempts)
		metric("pulse_delivery_errors_total", "counter", ds.StoreErrors)
		if info, err := os.Stat(cfg.DataPath); err == nil {
			metric("pulse_database_bytes", "gauge", info.Size())
		}
	}
	ready := func() error {
		if upstream != nil {
			st := upstream.Stats()
			if !st.Connected || !st.Subscribed {
				return errors.New("feed is not subscribed")
			}
			if st.LastSubmitError != "" {
				return errors.New("feed ingestion is not acknowledged")
			}
		}
		return nil
	}
	api := httpapi.Config{
		Token:  cfg.APIToken,
		Status: status, ExtraMetrics: extraMetrics, Ready: ready, Shutdown: ctx,
	}
	var client *market.Client
	if cfg.Twelve.APIKey != "" {
		client = market.New(cfg.Twelve.APIKey)
		api.Backtest = client.Backtest
		api.Warmup = client.Warmup
	}
	handler := httpapi.New(e, api, logger)
	srv := &http.Server{
		Addr: cfg.Addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	logger.Info("Pulse started", "address", listener.Addr().String(), "feed", cfg.FeedMode, "version", version)
	var wg sync.WaitGroup
	start := func(name string, fn func(context.Context) error) {
		wg.Go(func() {
			err := fn(ctx)
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
				fail(fmt.Errorf("%s: %w", name, err))
			}
		})
	}
	start("delivery", worker.Run)
	if client != nil {
		start("news", func(ctx context.Context) error { return client.PollNews(ctx, e, logger) })
	}
	if upstream != nil {
		start("feed", upstream.Run)
	}
	start("http", func(context.Context) error { return srv.Serve(listener) })
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("HTTP shutdown deadline reached")
		_ = srv.Close()
	}
	wg.Wait()
	logger.Info("Pulse stopped", "stats", e.Stats())
	if parent.Err() != nil {
		return nil
	}
	return context.Cause(ctx)
}

// A feed batch is a local optimization. Split oversized batches in order,
// keeping HTTP submissions atomic and retaining the original tick IDs.
func submitFeed(ctx context.Context, e *engine.Engine, ticks []domain.Tick) error {
	_, err := e.Submit(ctx, ticks)
	if errors.Is(err, engine.ErrAlertLimit) && len(ticks) > 1 {
		mid := len(ticks) / 2
		if err := submitFeed(ctx, e, ticks[:mid]); err != nil {
			return err
		}
		return submitFeed(ctx, e, ticks[mid:])
	}
	switch {
	case errors.Is(err, engine.ErrCapacity):
		return fmt.Errorf("%w: %v", feed.ErrCapacity, err)
	case errors.Is(err, engine.ErrValidation), errors.Is(err, engine.ErrConflict):
		return feed.ErrRejected
	default:
		return err
	}
}
