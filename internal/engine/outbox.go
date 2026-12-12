package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/adonese/pulse/internal/domain"
	bolt "go.etcd.io/bbolt"
)

func dueKey(t time.Time, cursor uint64) []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b[:8], uint64(t.UnixMilli()))
	binary.BigEndian.PutUint64(b[8:], cursor)
	return b
}

// Pending reads due items without leasing them. Run one dispatcher per database.
func (e *Engine) Pending(ctx context.Context, limit int) ([]domain.OutboxItem, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("%w: limit must be 1..1000", ErrValidation)
	}
	out := []domain.OutboxItem{}
	now := e.opts.Clock().UTC()
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bDue).Cursor()
		for k, id := c.First(); k != nil && len(out) < limit; k, id = c.Next() {
			if len(k) != 16 {
				return fmt.Errorf("corrupt outbox due key")
			}
			if int64(binary.BigEndian.Uint64(k[:8])) > now.UnixMilli() {
				break
			}
			b := tx.Bucket(bOutbox).Get(id)
			if b == nil {
				return fmt.Errorf("corrupt outbox reference")
			}
			var item domain.OutboxItem
			if err := json.Unmarshal(b, &item); err != nil {
				return err
			}
			if !item.Delivered && !item.Dead && !item.NextAttemptAt.After(now) {
				out = append(out, item)
			}
		}
		return nil
	})
	return out, err
}

func (e *Engine) MarkDelivery(ctx context.Context, id string, u domain.DeliveryUpdate) error {
	if u.Attempts < 1 || u.Attempts > 1_000_000 || u.Delivered && u.Dead || len(u.LastError) > 1024 {
		return fmt.Errorf("%w: invalid delivery update", ErrValidation)
	}
	if !u.Delivered && !u.Dead && (u.NextAttemptAt.IsZero() || u.NextAttemptAt.Year() < 1970 || u.NextAttemptAt.Year() > 9999) {
		return fmt.Errorf("%w: invalid next delivery time", ErrValidation)
	}
	u.NextAttemptAt = u.NextAttemptAt.UTC()
	return e.write(ctx, func() error {
		stats := e.Stats()
		err := e.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(bOutbox).Get([]byte(id))
			if b == nil {
				return ErrNotFound
			}
			var item domain.OutboxItem
			if err := json.Unmarshal(b, &item); err != nil {
				return err
			}
			if item.DeliveryUpdate == u {
				return nil
			}
			if item.Delivered || item.Dead {
				return fmt.Errorf("%w: delivery is already terminal", ErrConflict)
			}
			if u.Attempts != item.Attempts+1 {
				return fmt.Errorf("%w: attempt must advance exactly once", ErrConflict)
			}
			if err := tx.Bucket(bDue).Delete(dueKey(item.NextAttemptAt, item.Alert.Cursor)); err != nil {
				return err
			}
			item.DeliveryUpdate = u
			if u.Delivered {
				stats.PendingDeliveries--
				stats.DeliveredAlerts++
			} else if u.Dead {
				stats.PendingDeliveries--
				stats.DeadDeliveries++
			} else {
				if err := tx.Bucket(bDue).Put(dueKey(u.NextAttemptAt, item.Alert.Cursor), []byte(id)); err != nil {
					return err
				}
			}
			if err := putJSON(tx.Bucket(bOutbox), []byte(id), item); err != nil {
				return err
			}
			return saveStats(tx, stats)
		})
		if err == nil {
			e.publish(stats)
		}
		return err
	})
}

// Deliveries returns durable delivery history, including terminal failures.
// Its pagination cursor is OutboxItem.Alert.Cursor, shared with the alert log.
func (e *Engine) Deliveries(ctx context.Context, after uint64, limit int) ([]domain.OutboxItem, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("%w: limit must be 1..1000", ErrValidation)
	}
	out := []domain.OutboxItem{}
	if after == math.MaxUint64 {
		return out, nil
	}
	err := e.view(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket(bOutboxCursor).Cursor()
		for k, id := c.Seek(uintKey(after + 1)); k != nil && len(out) < limit; k, id = c.Next() {
			b := tx.Bucket(bOutbox).Get(id)
			if b == nil {
				return fmt.Errorf("corrupt outbox cursor reference")
			}
			var item domain.OutboxItem
			if err := json.Unmarshal(b, &item); err != nil {
				return err
			}
			out = append(out, item)
		}
		return nil
	})
	return out, err
}

func enqueue(tx *bolt.Tx, alert domain.Alert) error {
	item := domain.OutboxItem{
		Alert: alert, DeliveryUpdate: domain.DeliveryUpdate{NextAttemptAt: alert.CreatedAt},
	}
	id := []byte(alert.ID)
	if err := putJSON(tx.Bucket(bOutbox), id, item); err != nil {
		return err
	}
	if err := tx.Bucket(bOutboxCursor).Put(uintKey(alert.Cursor), id); err != nil {
		return err
	}
	return tx.Bucket(bDue).Put(dueKey(item.NextAttemptAt, alert.Cursor), id)
}
