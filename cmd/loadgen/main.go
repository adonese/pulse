// loadgen checks exact expected alert counts while measuring durable HTTP ingestion.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/adonese/pulse/internal/client"
	"github.com/adonese/pulse/internal/domain"
)

type result struct {
	Accepted, Duplicates, Stale, Alerts, ExpectedAlerts int
	Durations                                           []time.Duration
	Err                                                 error
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	base := flag.String("url", "http://127.0.0.1:8080", "Pulse base URL")
	count := flag.Int("ticks", 10000, "total unique ticks")
	rules := flag.Int("rules", 1000, "number of rules, distributed across symbols")
	symbols := flag.Int("symbols", 1, "number of instrument keys; 1 tests a hot instrument")
	workers := flag.Int("workers", 4, "independent ordered source streams")
	batchSize := flag.Int("batch", 256, "ticks per transaction")
	scenario := flag.String("scenario", "idle", "idle, crossings, or duplicates")
	rate := flag.Int("rate", 0, "approximate aggregate offered ticks/s; 0 sends as fast as acknowledgements allow")
	flag.Parse()
	if *count < 1 || *rules < 1 || *symbols < 1 || *symbols > 1024 ||
		*workers < 1 || *workers > 128 || *batchSize < 1 || *batchSize > 4096 || *rate < 0 {
		return fmt.Errorf("invalid load parameters")
	}
	if *scenario != "idle" && *scenario != "crossings" && *scenario != "duplicates" {
		return fmt.Errorf("scenario must be idle, crossings, or duplicates")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c, err := client.New(*base, os.Getenv("PULSE_API_TOKEN"))
	if err != nil {
		return err
	}
	var status struct {
		Mode string `json:"mode"`
	}
	if err := c.Call(ctx, "GET", "/v1/status", nil, &status); err != nil {
		return err
	}
	if status.Mode != "manual" {
		return fmt.Errorf("loadgen requires PULSE_FEED=manual for deterministic results")
	}
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		return err
	}
	runID := fmt.Sprintf("%x", random)
	instruments := make([]string, *symbols)
	for i := range instruments {
		instruments[i] = fmt.Sprintf("LOAD/%X/%04d", random, i)
	}
	rulesPerSymbol := make([]int, *symbols)
	threshold := domain.Decimal(100 * domain.Scale)
	if *scenario == "idle" {
		threshold = domain.Decimal(200 * domain.Scale)
	}
	for i := 0; i < *rules; i++ {
		idx := i % *symbols
		rulesPerSymbol[idx]++
		rule := domain.Rule{
			ID: fmt.Sprintf("load-%s-%d", runID, i), Name: "Load test",
			Instrument: instruments[idx], Kind: domain.CrossUp, Threshold: threshold, Mode: domain.Edge,
		}
		if err := c.Call(ctx, "PUT", "/v1/rules/"+rule.ID, rule, nil); err != nil {
			return fmt.Errorf("create rule %d: %w", i, err)
		}
	}
	start := time.Now()
	results := make([]result, *workers)
	repeats := 1
	if *scenario == "duplicates" {
		repeats = 2
	}
	var wg sync.WaitGroup
	for worker := range results {
		wg.Go(func() {
			out := &results[worker]
			n := *count / *workers
			if worker < *count%*workers {
				n++
			}
			prices := [...]int64{99, 100, 101, 102, 100, 99}
			source := fmt.Sprintf("load-%s-%d", runID, worker)
			for pos := 0; pos < n; {
				batch := make([]domain.Tick, 0, *batchSize)
				for len(batch) < *batchSize && pos < n {
					symbol := pos % *symbols
					step := pos / *symbols
					p := prices[step%len(prices)]
					if *scenario != "idle" && step%len(prices) == 2 {
						out.ExpectedAlerts += rulesPerSymbol[symbol]
					}
					batch = append(batch, domain.Tick{
						ID: fmt.Sprintf("%s-%d", source, pos), Source: source, Instrument: instruments[symbol],
						Price: domain.Decimal(p * domain.Scale), Time: start.Add(time.Duration(pos)).UTC(), Sequence: uint64(step + 1),
					})
					pos++
				}
				for range repeats {
					before := time.Now()
					res, err := c.Submit(ctx, batch)
					out.Durations = append(out.Durations, time.Since(before))
					if err != nil {
						out.Err = err
						return
					}
					out.Accepted += res.Accepted
					out.Duplicates += res.Duplicates
					out.Stale += res.Stale
					out.Alerts += res.Alerts
				}
				if *rate > 0 {
					deadline := start.Add(time.Duration(float64(pos) * float64(*workers) / float64(*rate) * float64(time.Second)))
					if wait := time.Until(deadline); wait > 0 {
						timer := time.NewTimer(wait)
						select {
						case <-ctx.Done():
							timer.Stop()
							out.Err = ctx.Err()
							return
						case <-timer.C:
						}
					}
				}
			}
		})
	}
	wg.Wait()

	elapsed := time.Since(start)
	sum := result{}
	for _, r := range results {
		if r.Err != nil {
			return r.Err
		}
		sum.Accepted += r.Accepted
		sum.Duplicates += r.Duplicates
		sum.Stale += r.Stale
		sum.Alerts += r.Alerts
		sum.ExpectedAlerts += r.ExpectedAlerts
		sum.Durations = append(sum.Durations, r.Durations...)
	}
	slices.Sort(sum.Durations)
	pct := func(p float64) float64 {
		if len(sum.Durations) == 0 {
			return 0
		}
		idx := int(float64(len(sum.Durations)-1) * p)
		return float64(sum.Durations[idx]) / float64(time.Millisecond)
	}
	expectedDuplicates := 0
	if *scenario == "duplicates" {
		expectedDuplicates = *count
	}
	passed := sum.Accepted == *count && sum.Duplicates == expectedDuplicates && sum.Stale == 0 && sum.Alerts == sum.ExpectedAlerts
	summary := map[string]any{
		"run_id": runID, "scenario": *scenario, "rules": *rules, "symbols": *symbols,
		"workers": *workers, "batch_size": *batchSize, "unique_ticks": *count,
		"accepted": sum.Accepted, "duplicates": sum.Duplicates, "stale": sum.Stale,
		"alerts": sum.Alerts, "expected_alerts": sum.ExpectedAlerts, "correctness_passed": passed,
		"elapsed_seconds":           elapsed.Seconds(),
		"accepted_ticks_per_second": float64(sum.Accepted) / elapsed.Seconds(),
		"batch_ack_ms":              map[string]float64{"p50": pct(.50), "p95": pct(.95), "p99": pct(.99)},
		"http_retries":              c.Retries.Load(),
		"measurement":               "HTTP batch acknowledgement, excluding rule setup",
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		return err
	}
	if !passed {
		return fmt.Errorf("correctness count mismatch")
	}
	return nil
}
