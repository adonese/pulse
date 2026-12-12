package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/adonese/pulse/internal/rules"
)

func TestDailyCreditBudgetAtScale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const users, symbolsPerUser = 200, 10
		c := New("test")
		var mu sync.Mutex
		requests := map[time.Time]int{}
		c.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
			minute := time.Now().UTC().Truncate(time.Minute)
			mu.Lock()
			requests[minute]++
			mu.Unlock()
			switch req.URL.Path {
			case "/time_series":
				return response(200, `{"values":[{"datetime":"1999-12-30","close":"99"},{"datetime":"1999-12-31","close":"101"}]}`), nil
			case "/earnings":
				return response(200, `{"earnings":[{"surprise_prc":1}]}`), nil
			default:
				return response(404, "{}"), nil
			}
		})
		var wg sync.WaitGroup
		for user := range users {
			wg.Go(func() {
				var r rules.Rule
				if err := json.Unmarshal([]byte(`{"name":"daily","condition":{"all":[
					{"left":{"price":{}},"op":"crosses_above","right":{"value":100}},
					{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}
				]}}`), &r); err != nil {
					t.Error(err)
					return
				}
				r.User = fmt.Sprint(user)
				for i := range symbolsPerUser {
					r.Symbols = append(r.Symbols, fmt.Sprintf("SYM%d", user*symbolsPerUser+i))
				}
				if err := r.Compile(); err != nil {
					t.Error(err)
					return
				}
				for range 2 { // The second pass must be served entirely from cache.
					alerts, err := c.Backtest(t.Context(), r, 30)
					if err != nil || len(alerts) != symbolsPerUser {
						t.Errorf("user %d got %d alerts: %v", user, len(alerts), err)
						return
					}
				}
			})
		}
		wg.Wait()
		total := 0
		for minute, n := range requests {
			if n > 610 {
				t.Errorf("%v: spent %d credits", minute, n)
			}
			total += n
		}
		if total != 4000 || len(requests) != 7 {
			t.Fatalf("expected 4000 requests over 7 minutes, got %v", requests)
		}
	})
}

func TestProviderRateLimitResumesAtMinuteBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New("test")
		time.Sleep(17 * time.Second)
		var times []time.Time
		c.http.Transport = transport(func(*http.Request) (*http.Response, error) {
			times = append(times, time.Now().UTC())
			switch len(times) {
			case 1:
				return response(429, "{}"), nil
			case 2:
				return response(200, `{"status":"error","code":429}`), nil
			default:
				return response(200, "{}"), nil
			}
		})
		if _, err := c.fetch(t.Context(), "time_series"); err != nil {
			t.Fatal(err)
		}
		if len(times) != 3 || times[1] != times[0].Truncate(time.Minute).Add(time.Minute) || times[2] != times[1].Add(time.Minute) {
			t.Fatalf("unexpected retries %v", times)
		}
	})
}

func TestCanceledCallerDoesNotFailOtherWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New("test")
		var attempts atomic.Int32
		c.http.Transport = transport(func(req *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			return response(200, "{}"), nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		get := func(ctx context.Context) error {
			_, err := c.get(ctx, "earnings", nil, time.Now().Add(time.Hour))
			return err
		}
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- get(ctx) }()
		synctest.Wait()
		go func() { second <- get(t.Context()) }()
		synctest.Wait()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := <-second; err != nil || attempts.Load() != 2 {
			t.Fatal(err, attempts.Load())
		}
	})
}
