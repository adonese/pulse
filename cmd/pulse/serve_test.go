package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
)

func TestFeedSplitsAlertBurstsInOrder(t *testing.T) {
	ctx := context.Background()
	e, err := engine.Open(filepath.Join(t.TempDir(), "feed.db"), engine.Options{MaxAlertsPerBatch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	_, err = e.PutRule(ctx, domain.Rule{ID: "a", Name: "a", Kind: domain.CrossUp, Threshold: 100, Instrument: "A", Mode: domain.Edge})
	if err != nil {
		t.Fatal(err)
	}
	var batch []domain.Tick
	for i, price := range []domain.Decimal{99, 101, 99, 102} {
		batch = append(batch, domain.Tick{Source: "test", ID: string(rune('a' + i)), Instrument: "A", Time: time.Unix(int64(i), 0), Price: price})
	}
	if err := submitFeed(ctx, e, batch); err != nil {
		t.Fatal(err)
	}
	alerts, err := e.Alerts(ctx, 0, 10)
	if err != nil || len(alerts) != 2 || alerts[0].TickID != "b" || alerts[1].TickID != "d" {
		t.Fatal(alerts, err)
	}
}
