package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

type Policy struct {
	MaxAttempts int
	Base        time.Duration
	Max         time.Duration
	Multiplier  float64
}

func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts: 5,
		Base:        100 * time.Millisecond,
		Max:         5 * time.Second,
		Multiplier:  2.0,
	}
}

func (p Policy) Do(ctx context.Context, fn func() error) error {
	var lastErr error

	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		lastErr = fn()
		if lastErr == nil {
			return nil
		}

		if attempt == p.MaxAttempts {
			break
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.Backoff(attempt)):
		}
	}

	return errors.Join(errors.New("all retry attempts exhausted"), lastErr)
}

// Backoff returns how long to wait after failed attempt number attempt
// (counted from 1): Base grown by Multiplier per earlier attempt, plus up to
// 50% jitter, never more than Max.
func (p Policy) Backoff(attempt int) time.Duration {
	delay := p.Base
	for i := 1; i < attempt && delay < p.Max; i++ {
		delay = min(time.Duration(float64(delay)*p.Multiplier), p.Max)
	}
	jitter := time.Duration(0)
	if half := int64(delay / 2); half > 0 {
		jitter = time.Duration(rand.Int64N(half))
	}
	return min(delay+jitter, p.Max)
}
