package app

import (
	"errors"
	"sync"
	"testing"
)

func TestReserveIsIdempotent(t *testing.T) {
	s := NewStore(map[string]int{"F": 10})
	if rem, replayed, err := s.Reserve("r1", "F", 3); err != nil || rem != 7 || replayed {
		t.Fatalf("first: %d %v %v", rem, replayed, err)
	}
	// A retry of the same call: no extra seats taken.
	if rem, replayed, err := s.Reserve("r1", "F", 3); err != nil || rem != 7 || !replayed {
		t.Fatalf("retry: %d %v %v", rem, replayed, err)
	}
	if _, _, err := s.Reserve("r1", "F", 4); !errors.Is(err, ErrReservationMismatch) {
		t.Fatalf("same id, different seats: %v", err)
	}
	if !s.Release("r1") || s.Release("r1") {
		t.Fatal("release must work once, then be a no-op")
	}
	if _, avail, _ := s.Availability("F"); avail != 10 {
		t.Fatalf("available = %d after release", avail)
	}
}

func TestNoOverselling(t *testing.T) {
	s := NewStore(map[string]int{"F": 12})
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for i := 0; i < 50; i++ { // 50 concurrent 1-seat reservations for 12 seats
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := s.Reserve(string(rune('A'+i)), "F", 1); err == nil {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if _, avail, _ := s.Availability("F"); ok != 12 || avail != 0 {
		t.Fatalf("%d succeeded, %d left: oversold", ok, avail)
	}
}
