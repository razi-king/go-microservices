// Package app holds inventory-service's logic. By convention no other service
// imports it (only the end-to-end test does): services share CONTRACTS
// (the .proto file), never each other's code.
package app

import (
	"errors"
	"sync"
)

var (
	ErrUnknownFlight       = errors.New("unknown flight")
	ErrNotEnoughSeats      = errors.New("not enough seats")
	ErrBadRequest          = errors.New("bad request")
	ErrReservationMismatch = errors.New("reservation id reused with different flight or seats")
)

// flight is one flight's seat counter.
type flight struct {
	capacity int
	reserved int
}

// reservation remembers what an id reserved, so retries return the same answer.
type reservation struct {
	flightID string
	seats    int
	released bool
}

// Store owns seat counts. It is the ONLY place that changes them: no other
// service touches inventory data directly, they must ask through gRPC. That
// rule ("each service owns its data") is what lets this team change the
// storage later without breaking anyone.
type Store struct {
	mu           sync.Mutex
	flights      map[string]*flight
	reservations map[string]*reservation // reservation id → what it did (the idempotency record)
}

// NewStore creates a store with the given capacities (flight id → seats).
func NewStore(capacity map[string]int) *Store {
	s := &Store{flights: map[string]*flight{}, reservations: map[string]*reservation{}}
	for id, c := range capacity {
		s.flights[id] = &flight{capacity: c}
	}
	return s
}

// DefaultFlights is the demo inventory.
func DefaultFlights() map[string]int {
	return map[string]int{"6E-2031": 180, "AI-865": 160, "QP-1102": 12}
}

// Availability returns (capacity, available).
func (s *Store) Availability(flightID string) (int, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.flights[flightID]
	if !ok {
		return 0, 0, ErrUnknownFlight
	}
	return f.capacity, f.capacity - f.reserved, nil
}

// Reserve takes `seats` seats from a flight for reservation id `id`.
//
// IDEMPOTENCY: the first call with an id does the work and records it. Any
// later call with the same id returns the recorded result (replayed=true) and
// changes nothing. So when booking-service times out and retries, the seats
// are taken once, not twice.
func (s *Store) Reserve(id, flightID string, seats int) (remaining int, replayed bool, err error) {
	if id == "" || seats < 1 || seats > 9 {
		return 0, false, ErrBadRequest
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.flights[flightID]
	if !ok {
		return 0, false, ErrUnknownFlight
	}
	if r, seen := s.reservations[id]; seen {
		if r.flightID != flightID || r.seats != seats {
			return 0, false, ErrReservationMismatch // same key, different request: a client bug
		}
		return f.capacity - f.reserved, true, nil
	}
	if f.capacity-f.reserved < seats {
		return f.capacity - f.reserved, false, ErrNotEnoughSeats
	}
	f.reserved += seats
	s.reservations[id] = &reservation{flightID: flightID, seats: seats}
	return f.capacity - f.reserved, false, nil
}

// Release gives a reservation's seats back. Releasing twice is a no-op
// (released=false), and releasing an unknown id is also fine: it may never
// have been reserved because the reserve call itself failed.
func (s *Store) Release(id string) (released bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reservations[id]
	if !ok || r.released {
		return false
	}
	s.flights[r.flightID].reserved -= r.seats
	r.released = true
	return true
}
