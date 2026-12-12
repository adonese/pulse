package feed

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/adonese/pulse/internal/domain"
)

// Replay reads NDJSON in order. Earlier batches remain committed on error.
func Replay(ctx context.Context, r io.Reader, size int, submit SubmitFunc) error {
	if size < 1 || size > 4096 {
		return errors.New("batch must be 1..4096")
	}
	if r == nil || submit == nil {
		return errors.New("replay reader and submit function are required")
	}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	batch := make([]domain.Tick, 0, size)
	line := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := submit(ctx, batch); err != nil {
			return fmt.Errorf("replay batch ending at line %d was not acknowledged: %w", line, err)
		}
		batch = batch[:0]
		return nil
	}
	for scanner.Scan() {
		line++
		if err := ctx.Err(); err != nil {
			return err
		}
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		var tick domain.Tick
		if err := decoder.Decode(&tick); err != nil {
			return fmt.Errorf("invalid replay JSON at line %d: %w", line, err)
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return fmt.Errorf("multiple JSON values at replay line %d", line)
		}
		tick.Time = tick.Time.UTC()
		if err := tick.Validate(); err != nil {
			return fmt.Errorf("invalid replay tick at line %d: %w", line, err)
		}
		batch = append(batch, tick)
		if len(batch) == cap(batch) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("cannot read replay after line %d: %w", line, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return flush()
}
