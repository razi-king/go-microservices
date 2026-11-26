package app

import (
	"sync"
)

// Store keeps bookings AND the outbox, and changes both in ONE atomic step.
//
// THE TRANSACTIONAL OUTBOX PATTERN. We must save the booking and publish
// "booking.confirmed". Doing them separately fails badly either way:
//   - save, then publish → crash in between: booking exists, no email ever sent
//   - publish, then save → crash in between: email sent for a booking that does not exist
//
// Instead we write the event into an OUTBOX table in the SAME transaction as
// the booking. Either both are saved or neither. A separate RELAY (outbox.go)
// then publishes outbox entries to Kafka and marks them done, retrying until
// it succeeds. Result: every saved booking's event is published AT LEAST once.
//
// Here the "transaction" is one mutex around two in-memory structures. With
// Postgres it would be one BEGIN ... COMMIT around INSERT INTO bookings and
// INSERT INTO outbox (see Project 2 for how transactions work).
type Store struct {
	mu       sync.Mutex
	bookings map[string]*Booking
	outbox   []OutboxEntry // FIFO QUEUE: appended at the back, published from the front
	nextSeq  int64
}

func NewStore() *Store { return &Store{bookings: map[string]*Booking{}} }

// SaveWithEvent stores a new booking and its event atomically.
func (s *Store) SaveWithEvent(b Booking, e OutboxEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bookings[b.ID] = &b
	s.enqueue(e)
}

// CancelWithEvent marks a booking cancelled and enqueues its event atomically.
func (s *Store) CancelWithEvent(id string, e OutboxEntry) (Booking, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.bookings[id]
	if !ok {
		return Booking{}, ErrNotFound
	}
	if b.Status == StatusCancelled {
		return Booking{}, ErrAlreadyCancelled
	}
	b.Status = StatusCancelled
	s.enqueue(e)
	return *b, nil
}

func (s *Store) enqueue(e OutboxEntry) {
	s.nextSeq++
	e.Seq = s.nextSeq
	s.outbox = append(s.outbox, e)
}

// Get returns a copy of a booking.
func (s *Store) Get(id string) (Booking, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.bookings[id]
	if !ok {
		return Booking{}, ErrNotFound
	}
	return *b, nil
}

// Pending returns up to limit unpublished entries, OLDEST FIRST.
func (s *Store) Pending(limit int) []OutboxEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := min(limit, len(s.outbox))
	return append([]OutboxEntry(nil), s.outbox[:n]...) // a copy: the relay works without holding our lock
}

// MarkPublished removes entries up to and including seq from the front.
//
// Because entries are published strictly in order, "everything up to seq is
// done" is enough: removing from the FRONT of a slice is just re-slicing, O(1).
func (s *Store) MarkPublished(upToSeq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := 0
	for i < len(s.outbox) && s.outbox[i].Seq <= upToSeq {
		i++
	}
	s.outbox = s.outbox[i:]
	if len(s.outbox) == 0 {
		s.outbox = nil // let the old backing array be garbage-collected
	}
}

// OutboxLen is for metrics: how many events wait to be published.
func (s *Store) OutboxLen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.outbox)
}
