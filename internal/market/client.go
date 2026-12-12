// Package market shares Twelve Data requests across users and rules.
package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

const (
	cacheLimit       = 64 << 20
	creditsPerMinute = 610
)

type entry struct {
	data    []byte
	expires time.Time
	ready   chan struct{}
	err     error
}

type Client struct {
	key    string
	http   *http.Client
	mu     sync.Mutex
	cache  map[string]*entry
	bytes  int
	minute time.Time
	used   int
}

func New(key string) *Client {
	return &Client{
		key:   key,
		http:  &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		cache: map[string]*entry{},
	}
}

func (c *Client) reserve(ctx context.Context) (time.Time, error) {
	for {
		if err := ctx.Err(); err != nil {
			return time.Time{}, err
		}
		c.mu.Lock()
		minute := time.Now().UTC().Truncate(time.Minute)
		if minute != c.minute {
			c.minute = minute
			c.used = 0
		}
		if c.used < creditsPerMinute {
			c.used++
			c.mu.Unlock()
			return minute, nil
		}
		next := c.minute.Add(time.Minute)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-time.After(time.Until(next)):
		}
	}
}

func (c *Client) fetch(ctx context.Context, path string) ([]byte, error) {
	for {
		issued, err := c.reserve(ctx)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.twelvedata.com/"+path, nil)
		if err != nil {
			return nil, errors.New("invalid data request")
		}
		req.Header.Set("Authorization", "apikey "+c.key)
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, errors.New("market data request failed")
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		_ = resp.Body.Close()
		if err != nil {
			return nil, errors.New("could not read Twelve Data response")
		}
		var status struct {
			Code   int    `json:"code"`
			Status string `json:"status"`
		}
		_ = json.Unmarshal(body, &status)
		code := resp.StatusCode
		if code == http.StatusOK && status.Status == "error" && status.Code != 0 {
			code = status.Code
		}
		used, _ := strconv.Atoi(resp.Header.Get("api-credits-used"))
		c.mu.Lock()
		if code == http.StatusTooManyRequests {
			c.minute = time.Now().UTC().Truncate(time.Minute)
			c.used = creditsPerMinute
		} else if c.minute.Equal(issued) {
			// A late response must not consume the next minute's budget.
			c.used = max(c.used, used)
		}
		c.mu.Unlock()
		switch code {
		case 429:
			continue
		case 400, 404:
			return nil, errUnavailable
		case 200:
			if status.Status == "error" || !json.Valid(body) {
				return nil, errors.New("invalid Twelve Data response")
			}
			return body, nil
		default:
			return nil, fmt.Errorf("market data provider returned HTTP %d", code)
		}
	}
}

var errUnavailable = errors.New("symbol or data unavailable")

func (c *Client) get(ctx context.Context, endpoint string, query url.Values, expires time.Time) ([]byte, error) {
	path := endpoint + "?" + query.Encode()
	for {
		c.mu.Lock()
		item := c.cache[path]
		if item == nil {
			break
		}
		if item.ready != nil {
			done := item.ready
			c.mu.Unlock()
			select {
			case <-done:
				// Another request owned the fetch. Its cancellation does not
				// cancel callers that are still waiting for the same data.
				if ctx.Err() == nil && (errors.Is(item.err, context.Canceled) || errors.Is(item.err, context.DeadlineExceeded)) {
					continue
				}
				return item.data, item.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if time.Now().Before(item.expires) {
			c.mu.Unlock()
			return item.data, item.err
		}
		c.bytes -= len(item.data) + len(path)
		break
	}
	item := &entry{ready: make(chan struct{}), expires: expires}
	c.cache[path] = item
	c.mu.Unlock()

	data, err := c.fetch(ctx, path)
	if err != nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	item.data, item.err = data, err
	close(item.ready)
	item.ready = nil
	if err != nil && !errors.Is(err, errUnavailable) {
		delete(c.cache, path)
	} else {
		c.bytes += len(data) + len(path)
		if c.bytes > cacheLimit || len(c.cache) > 20000 {
			for key, old := range c.cache {
				if old.ready == nil {
					c.bytes -= len(old.data) + len(key)
					delete(c.cache, key)
					if c.bytes < cacheLimit*3/4 && len(c.cache) < 15000 {
						break
					}
				}
			}
		}
	}
	return data, err
}
