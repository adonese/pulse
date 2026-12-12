package engine

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/rules"
	bolt "go.etcd.io/bbolt"
)

var bCandles = []byte("indicator_closes")
var bBaseline = []byte("baseline")

// Each shared indicator has one ordered journal. Keep it on disk, separate
// from the rolling state decoded on every batch. A candle is keyed by the
// minute that supplied its close, including when an interval ended in a gap.
func journalKey(sym, key string) []byte {
	id := sha256.Sum256([]byte(sym + "\x00" + key))
	return id[:]
}

func minuteKey(t time.Time) []byte {
	// Flip the sign bit to keep pre-1970 historical data in chronological order.
	return uintKey(uint64(t.Truncate(time.Minute).Unix()) ^ (1 << 63))
}

func seedSeries(tx *bolt.Tx, sym, key string, s *rules.Series, ind rules.Indicator, candles []Candle) error {
	if len(candles) == 0 {
		return nil
	}
	b, err := tx.Bucket(bCandles).CreateBucket(journalKey(sym, key))
	if err != nil {
		return err
	}
	b.FillPercent = 1
	for _, candle := range candles {
		// REST provides the interval start. Its final minute owns the close.
		end := candle.Start.Add(ind.Duration() - time.Minute)
		if err := b.Put(minuteKey(end), uintKey(math.Float64bits(candle.Close))); err != nil {
			return err
		}
		s.AddClose(ind, candle.Close)
	}
	return nil
}

func saveClose(tx *bolt.Tx, sym, key string, s *rules.Series, minute time.Time) error {
	root := tx.Bucket(bCandles)
	id := journalKey(sym, key)
	b := root.Bucket(id)
	if b == nil {
		var err error
		b, err = root.CreateBucket(id)
		if err != nil {
			return err
		}
		// Upgraded databases have rolling state but no earlier journal.
		if s.Count > 0 {
			if err := putJSON(b, bBaseline, s); err != nil {
				return err
			}
		}
	}
	if minute.IsZero() {
		minute = s.Start
	}
	return b.Put(minuteKey(minute), uintKey(math.Float64bits(s.Close)))
}

func deleteCandles(tx *bolt.Tx, sym, key string) error {
	root := tx.Bucket(bCandles)
	id := journalKey(sym, key)
	if root.Bucket(id) == nil {
		return nil
	}
	return root.DeleteBucket(id)
}

// An old minute only changes indicators whose candle closed on that minute.
// Rebuild from the same inputs as normal evaluation, without replaying alerts
// or treating the corrected price as the current quote.
func correctMarket(tx *bolt.Tx, sym string, w *watch, m *market, tick domain.Tick) (bool, error) {
	found := false
	minute := minuteKey(tick.Time)
	price := float64(tick.Price) / float64(domain.Scale)
	for key, ind := range w.indicators {
		b := tx.Bucket(bCandles).Bucket(journalKey(sym, key))
		if b == nil {
			continue
		}
		old := b.Get(minute)
		if old == nil {
			continue
		}
		found = true
		if len(old) == 8 && binary.BigEndian.Uint64(old) == math.Float64bits(price) {
			continue
		}
		if err := b.Put(minute, uintKey(math.Float64bits(price))); err != nil {
			return false, err
		}
		var rebuilt rules.Series
		if data := b.Get(bBaseline); data != nil {
			if err := json.Unmarshal(data, &rebuilt); err != nil {
				return false, err
			}
		}
		// The live candle remains unfinished. Iterating the bucket keeps
		// memory bounded even for recursive indicators with a long history.
		current := m.Series[key]
		rebuilt.Start, rebuilt.Close = current.Start, current.Close
		err := b.ForEach(func(k, v []byte) error {
			if string(k) == string(bBaseline) {
				return nil
			}
			if len(v) != 8 {
				return errors.New("invalid indicator close")
			}
			rebuilt.AddClose(ind, math.Float64frombits(binary.BigEndian.Uint64(v)))
			return nil
		})
		if err != nil {
			return false, err
		}
		m.Series[key] = &rebuilt
		// Compare the next tick with the corrected observation. A correction
		// by itself cannot create a fresh crossing.
		if _, ok := m.Previous.Data[key]; ok {
			m.Previous.Data[key] = rebuilt.Value
		}
	}
	return found, nil
}
