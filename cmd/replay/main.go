// replay sends normalized newline-delimited JSON to a running Pulse instance.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/adonese/pulse/internal/client"
	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/feed"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	base := flag.String("url", "http://127.0.0.1:8080", "Pulse base URL")
	file := flag.String("file", "-", "normalized NDJSON file; - reads stdin")
	size := flag.Int("batch", 256, "ticks per atomic HTTP request")
	flag.Parse()
	c, err := client.New(*base, os.Getenv("PULSE_API_TOKEN"))
	if err != nil {
		return err
	}
	var in io.Reader = os.Stdin
	if *file != "-" {
		f, err := os.Open(*file)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		in = f
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var total domain.BatchResult
	err = feed.Replay(ctx, in, *size, func(ctx context.Context, batch []domain.Tick) error {
		res, err := c.Submit(ctx, batch)
		if err != nil {
			return err
		}
		total.Accepted += res.Accepted
		total.Duplicates += res.Duplicates
		total.Stale += res.Stale
		total.Alerts += res.Alerts
		total.LastCursor = res.LastCursor
		return nil
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"accepted": total.Accepted, "duplicates": total.Duplicates,
		"stale": total.Stale, "alerts": total.Alerts,
		"last_cursor": total.LastCursor, "http_retries": c.Retries.Load(),
	})
}
