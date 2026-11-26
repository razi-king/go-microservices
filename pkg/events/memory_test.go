package events

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestBusRedeliversAfterFailure(t *testing.T) {
	b := NewBus()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	got := make(chan string, 10)
	go b.Subscribe(ctx, "t", "g", func(_ context.Context, m Message) error {
		if calls.Add(1) == 1 {
			return errors.New("first attempt fails")
		}
		got <- m.Key
		return nil
	})
	b.Publish(ctx, "t", Message{Key: "a"}, Message{Key: "b"})
	for _, want := range []string{"a", "b"} {
		select {
		case k := <-got:
			if k != want {
				t.Fatalf("got %s want %s (order must be kept)", k, want)
			}
		case <-time.After(time.Second):
			t.Fatal("timeout")
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("calls = %d, want 3 (a failed once, then a, b)", calls.Load())
	}
}

func TestEventRoundTrip(t *testing.T) {
	e := Event{ID: "e1", Type: TypeBookingConfirmed, Version: 1, BookingID: "b1", Seats: 2}
	m, err := e.Encode()
	if err != nil || m.Key != "b1" {
		t.Fatal("key must be the booking id (per-booking ordering)")
	}
	back, _ := Decode(m)
	if back.ID != "e1" || back.Seats != 2 {
		t.Fatalf("got %+v", back)
	}
}
