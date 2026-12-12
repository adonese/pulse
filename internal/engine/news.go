package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"time"

	"github.com/adonese/pulse/internal/rules"
	bolt "go.etcd.io/bbolt"
)

var bNews = []byte("news_rules")
var bSeenNews = []byte("news_seen")

type NewsRule struct {
	User, ID string
	Since    time.Time
}

type Release struct {
	ID    string    `json:"id"`
	Time  time.Time `json:"datetime"`
	Title string    `json:"title"`
}

func (e *Engine) NewsRules(ctx context.Context) (map[string][]NewsRule, error) {
	symbols := map[string][]NewsRule{}
	err := e.view(ctx, func(tx *bolt.Tx) error {
		return tx.Bucket(bNews).ForEach(func(key, data []byte) error {
			var sub NewsRule
			sub.User, sub.ID, _ = strings.Cut(string(key), "\x00")
			if err := json.Unmarshal(data, &sub.Since); err != nil {
				return err
			}
			var rule rules.Rule
			if err := json.Unmarshal(tx.Bucket(bUserRules).Get(key), &rule); err != nil {
				return err
			}
			for _, sym := range rule.Symbols {
				symbols[sym] = append(symbols[sym], sub)
			}
			return nil
		})
	})
	return symbols, err
}

func (e *Engine) PublishNews(ctx context.Context, symbol string, subs []NewsRule, items []Release) error {
	return e.write(ctx, func() error {
		return e.db.Update(func(tx *bolt.Tx) error {
			seen := tx.Bucket(bSeenNews)
			now := e.opts.Clock().UTC()
			for _, sub := range subs {
				if tx.Bucket(bNews).Get(userKey(sub.User, sub.ID)) == nil {
					continue
				}
				for _, item := range items {
					if item.ID == "" || item.Time.Before(sub.Since) {
						continue
					}
					id := stableAlertID(sub.ID+"\x00"+symbol, sha256.Sum256([]byte(item.ID)))
					if seen.Get([]byte(id)) != nil {
						continue
					}
					a := rules.Alert{ID: id, RuleID: sub.ID, Symbol: symbol, DetectedAt: &now, TriggeredAt: item.Time.UTC().Format(time.RFC3339Nano), Values: map[string]any{"title": item.Title, "release_id": item.ID}}
					if err := storeAlert(tx, sub.User, a); err != nil {
						return err
					}
					if err := seen.Put([]byte(id), []byte{1}); err != nil {
						return err
					}
				}
			}
			return nil
		})
	})
}
