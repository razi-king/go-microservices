package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDo(t *testing.T) {
	p := Policy{Attempts: 4, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}
	calls := 0
	err := p.Do(context.Background(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("flaky")
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("err=%v calls=%d, want success on the 3rd call", err, calls)
	}

	permanent := errors.New("not enough seats")
	p.Retryable = func(e error) bool { return !errors.Is(e, permanent) }
	calls = 0
	if err := p.Do(context.Background(), func(context.Context) error { calls++; return permanent }); err != permanent || calls != 1 {
		t.Fatalf("permanent errors must not be retried (calls=%d)", calls)
	}
}

func TestBackoffBounds(t *testing.T) {
	p := Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}
	for attempt := 0; attempt < 70; attempt++ { // 70 also checks the overflow guard
		want := min(p.BaseDelay<<min(attempt, 20), p.MaxDelay)
		for i := 0; i < 50; i++ {
			if d := p.Backoff(attempt); d < 0 || d > want {
				t.Fatalf("attempt %d: %v outside [0, %v]", attempt, d, want)
			}
		}
	}
}
