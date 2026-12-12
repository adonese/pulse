package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

// Measure durable Submit calls after rule initialization.
func BenchmarkDurableNoCrossing(b *testing.B) {
	for _, rules := range []int{0, 100, 1000} {
		b.Run(fmt.Sprintf("rules_%d", rules), func(b *testing.B) {
			e, err := Open(filepath.Join(b.TempDir(), "engine.db"), Options{})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = e.Close() }()
			ctx := context.Background()
			for i := 0; i < rules; i++ {
				_, err := e.PutRule(ctx, domain.Rule{ID: fmt.Sprint(i), Name: "idle threshold", Instrument: "BTC/USD", Kind: domain.CrossUp, Threshold: decimal("200"), Mode: domain.Edge})
				if err != nil {
					b.Fatal(err)
				}
			}
			if _, err := e.Submit(ctx, []domain.Tick{testTick("initial", "99", 0)}); err != nil {
				b.Fatal(err)
			}
			const size = 256
			batch := make([]domain.Tick, size)
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				for i := range batch {
					seq := n*size + i + 1
					batch[i] = domain.Tick{ID: fmt.Sprint(seq), Source: "test", Instrument: "BTC/USD", Price: decimal("100"), Time: baseTime.Add(time.Duration(seq) * time.Millisecond)}
				}
				if _, err := e.Submit(ctx, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "ticks/s")
		})
	}
}

func BenchmarkDurableCrossing(b *testing.B) {
	e, err := Open(filepath.Join(b.TempDir(), "engine.db"), Options{EnableOutbox: true})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err := e.PutRule(ctx, domain.Rule{ID: fmt.Sprint(i), Name: "crossing", Instrument: "BTC/USD", Kind: domain.CrossUp, Threshold: decimal("100"), Mode: domain.Edge})
		if err != nil {
			b.Fatal(err)
		}
	}
	if _, err := e.Submit(ctx, []domain.Tick{testTick("initial", "99", 0)}); err != nil {
		b.Fatal(err)
	}
	const size = 64
	batch := make([]domain.Tick, size)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		for i := range batch {
			seq := n*size + i + 1
			price := domain.Decimal(99 * domain.Scale)
			if i%2 == 0 {
				price = domain.Decimal(101 * domain.Scale)
			}
			batch[i] = domain.Tick{ID: fmt.Sprint(seq), Source: "test", Instrument: "BTC/USD", Price: price, Time: baseTime.Add(time.Duration(seq) * time.Millisecond)}
		}
		if _, err := e.Submit(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "ticks/s")
}

// Flat prices isolate the cost of storing a sixty-second window at different
// sample rates. Each measured batch contains 256 ticks.
func BenchmarkDurablePercentWindow(b *testing.B) {
	for _, points := range []int{61, 10_000, 50_000} {
		b.Run(fmt.Sprintf("retained_%d", points), func(b *testing.B) {
			e, err := Open(filepath.Join(b.TempDir(), "window.db"), Options{MaxBatchTicks: max(points, 256), MaxHistoryPoints: points + 1024})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = e.Close() }()
			ctx := context.Background()
			_, err = e.PutRule(ctx, domain.Rule{ID: "window", Name: "one-percent in sixty seconds", Instrument: "BTC/USD", Kind: domain.PercentUp, ChangeBPS: 100, WindowSeconds: 60, Mode: domain.Edge})
			if err != nil {
				b.Fatal(err)
			}
			step := time.Minute / time.Duration(points-1)
			price := domain.Decimal(100 * domain.Scale)
			makeTick := func(seq int) domain.Tick {
				return domain.Tick{ID: fmt.Sprint(seq), Source: "window_benchmark", Instrument: "BTC/USD", Price: price, Time: baseTime.Add(time.Duration(seq) * step), Sequence: uint64(seq + 1)}
			}
			initial := make([]domain.Tick, points)
			for i := range initial {
				initial[i] = makeTick(i)
			}
			if _, err = e.Submit(ctx, initial); err != nil {
				b.Fatal(err)
			}
			const batchSize = 256
			batch := make([]domain.Tick, batchSize)
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				for i := range batch {
					batch[i] = makeTick(points + n*batchSize + i)
				}
				result, err := e.Submit(ctx, batch)
				if err != nil {
					b.Fatal(err)
				}
				if result.Accepted != batchSize || result.Alerts != 0 {
					b.Fatalf("unexpected batch result: %+v", result)
				}
			}
			b.StopTimer()
			elapsed := b.Elapsed()
			b.ReportMetric(float64(b.N*batchSize)/elapsed.Seconds(), "ticks/s")
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N*batchSize), "ns/tick")
			b.ReportMetric(float64(e.Stats().HistoryPoints), "retained-points")
			encoded, err := json.Marshal(e.streams[streamKey("window_benchmark", "BTC/USD")])
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(len(encoded)), "stream-json-bytes/op")
		})
	}
}
