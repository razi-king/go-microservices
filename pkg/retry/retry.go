// Package retry runs an operation again after failures, waiting longer each time.
//
// WHY "EXPONENTIAL BACKOFF WITH JITTER"?
//   - Exponential: wait 100 ms, 200 ms, 400 ms, 800 ms... A struggling service
//     gets more and more breathing room instead of a constant hammering.
//   - Jitter (randomness): if 1,000 clients all failed at the same moment and
//     all wait exactly 200 ms, they all retry at the same moment again (the
//     "thundering herd"). "Full jitter" waits a RANDOM time between 0 and the
//     exponential value, spreading retries out. AWS measured this as the best
//     simple strategy.
//
// ONLY RETRY WHAT IS SAFE TO REPEAT. Retrying "charge the card" can charge
// twice; retrying an IDEMPOTENT call (like ReserveSeats with the same
// reservation id) cannot. The caller decides with the Retryable function.
package retry

import (
	"context"
	"math/rand/v2"
	"time"
)

// Policy configures retries.
type Policy struct {
	Attempts  int           // total tries, including the first (3 = 1 try + 2 retries)
	BaseDelay time.Duration // first wait before jitter
	MaxDelay  time.Duration // cap so waits do not grow forever
	// Retryable says whether an error is worth retrying (nil = retry everything).
	Retryable func(error) bool
}

// Do calls fn until it succeeds, the error is not retryable, attempts run out,
// or ctx is cancelled. It returns the last error.
func (p Policy) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	var err error
	for attempt := 0; attempt < max(p.Attempts, 1); attempt++ {
		if err = fn(ctx); err == nil {
			return nil
		}
		if p.Retryable != nil && !p.Retryable(err) {
			return err // e.g. "not enough seats": retrying will not change the answer
		}
		if attempt == p.Attempts-1 {
			break // no wait after the final attempt
		}
		select {
		case <-time.After(p.Backoff(attempt)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

// Backoff returns the wait before retry number `attempt` (0-based):
// a random duration in [0, min(MaxDelay, BaseDelay × 2^attempt)].
func (p Policy) Backoff(attempt int) time.Duration {
	ceiling := p.BaseDelay << attempt // << is a bit shift: × 2^attempt
	if ceiling <= 0 || (p.MaxDelay > 0 && ceiling > p.MaxDelay) {
		ceiling = p.MaxDelay // the <= 0 check also catches overflow for huge attempts
	}
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}
