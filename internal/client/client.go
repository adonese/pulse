// Package client handles HTTP retries for replay and loadgen.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/adonese/pulse/internal/domain"
)

type Client struct {
	base, token string
	http        *http.Client
	Retries     atomic.Uint64
}

func New(base, token string) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid API base URL")
	}
	if token == "" {
		return nil, fmt.Errorf("set PULSE_API_TOKEN")
	}
	return &Client{
		base: strings.TrimRight(base, "/"), token: token,
		http: &http.Client{
			Timeout:       30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func (c *Client) Call(ctx context.Context, method, path string, body, out any) error {
	var payload []byte
	var err error
	if body != nil {
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	for attempt := 0; attempt < 6; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, callErr := c.http.Do(req)
		retry := callErr != nil
		if callErr == nil {
			b, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 && readErr == nil {
				if out != nil {
					return json.Unmarshal(b, out)
				}
				return nil
			}
			retry = readErr != nil || resp.StatusCode == 429 || resp.StatusCode >= 500
			if readErr != nil {
				err = fmt.Errorf("read API response: %w", readErr)
			} else {
				err = fmt.Errorf("API HTTP %d: %.500s", resp.StatusCode, b)
			}
		} else {
			err = fmt.Errorf("API connection failed: %w", callErr)
		}
		if !retry || attempt == 5 {
			return err
		}
		c.Retries.Add(1)
		timer := time.NewTimer(time.Duration(100*(1<<attempt)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (c *Client) Submit(ctx context.Context, ticks []domain.Tick) (domain.BatchResult, error) {
	var out domain.BatchResult
	err := c.Call(ctx, "POST", "/v1/ticks", map[string]any{"ticks": ticks}, &out)
	return out, err
}
