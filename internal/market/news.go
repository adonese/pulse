package market

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"slices"
	"time"

	"github.com/adonese/pulse/internal/engine"
)

// Fetch each symbol once per poll regardless of the number of subscribers.
func (c *Client) PollNews(ctx context.Context, e *engine.Engine, log *slog.Logger) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		symbols, err := e.NewsRules(ctx)
		if err != nil {
			return err
		}
		for name, subs := range symbols {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			data, err := c.get(ctx, "press_releases", url.Values{"symbol": {name}, "outputsize": {"10"}}, time.Now().Add(50*time.Second))
			if err != nil {
				log.Warn("press release data unavailable", "symbol", name, "error", err)
				continue
			}
			var response struct {
				Releases []engine.Release `json:"press_releases"`
			}
			if err := json.Unmarshal(data, &response); err != nil {
				log.Warn("invalid press release data", "symbol", name)
				continue
			}
			slices.Reverse(response.Releases)
			if err := e.PublishNews(ctx, name, subs, response.Releases); err != nil {
				return err
			}
		}
		timer.Reset(time.Minute)
	}
}
