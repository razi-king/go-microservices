package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"time"

	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/trace"
)

// Service implements the booking use cases across two services.
type Service struct {
	store *Store
	inv   Inventory
	now   func() time.Time
}

func NewService(s *Store, inv Inventory, now func() time.Time) *Service {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Service{store: s, inv: inv, now: now}
}

// BookRequest is the HTTP body for a new booking.
type BookRequest struct {
	FlightID string `json:"flightId"`
	Seats    int    `json:"seats"`
	Email    string `json:"email"`
}

// Book reserves seats in inventory-service, then saves the booking and its
// event together.
//
// THERE IS NO TRANSACTION ACROSS SERVICES. Inventory and booking have separate
// data, so we cannot BEGIN...COMMIT across both. Instead this is a tiny SAGA:
// a sequence of local steps, where a later failure is undone by a
// COMPENSATING action on the earlier ones:
//
//  1. inventory.Reserve(id)            ← if this fails: nothing to undo
//  2. store.SaveWithEvent(booking)     ← if this failed: inventory.Release(id)
//
// (With the in-memory store step 2 cannot fail; with a database it can, and
// the release is what keeps the seat counts honest.)
func (s *Service) Book(ctx context.Context, req BookRequest) (Booking, error) {
	if err := validate(req); err != nil {
		return Booking{}, err
	}
	id := newID()
	if _, err := s.inv.Reserve(ctx, id, req.FlightID, req.Seats); err != nil {
		return Booking{}, err
	}
	b := Booking{ID: id, FlightID: req.FlightID, Seats: req.Seats, Email: strings.ToLower(req.Email),
		Status: StatusConfirmed, CreatedAt: s.now()}
	s.store.SaveWithEvent(b, s.entry(ctx, events.TypeBookingConfirmed, b))
	slog.Info("booking confirmed", "booking", id, "flight", b.FlightID, "seats", b.Seats, "trace", trace.TraceIDFrom(ctx))
	return b, nil
}

// Get returns a booking.
func (s *Service) Get(_ context.Context, id string) (Booking, error) { return s.store.Get(id) }

// Cancel releases the seats and records the cancellation (with its event).
// Release first: if it fails, the booking stays confirmed and the user can
// retry; we never mark cancelled while inventory still holds the seats.
func (s *Service) Cancel(ctx context.Context, id string) (Booking, error) {
	b, err := s.store.Get(id)
	if err != nil {
		return Booking{}, err
	}
	if b.Status == StatusCancelled {
		return Booking{}, ErrAlreadyCancelled
	}
	if err := s.inv.Release(ctx, id); err != nil {
		return Booking{}, err
	}
	b.Status = StatusCancelled
	return s.store.CancelWithEvent(id, s.entry(ctx, events.TypeBookingCancelled, b))
}

// Availability passes through to inventory-service.
func (s *Service) Availability(ctx context.Context, flightID string) (int, int, error) {
	return s.inv.Availability(ctx, flightID)
}

// entry builds an outbox entry for a booking (shared by Book and Cancel: DRY).
func (s *Service) entry(ctx context.Context, typ string, b Booking) OutboxEntry {
	e := OutboxEntry{Event: events.Event{ID: newID(), Type: typ, Version: 1, OccurredAt: s.now(),
		BookingID: b.ID, FlightID: b.FlightID, Seats: b.Seats, Email: b.Email}}
	if c, ok := trace.FromContext(ctx); ok {
		e.Traceparent = c.Traceparent()
	}
	return e
}

// validate collects request problems.
func validate(r BookRequest) error {
	var probs []string
	if strings.TrimSpace(r.FlightID) == "" {
		probs = append(probs, "flightId is required")
	}
	if r.Seats < 1 || r.Seats > 9 {
		probs = append(probs, "seats must be 1-9")
	}
	if _, err := mail.ParseAddress(r.Email); err != nil { // standard-library email syntax check
		probs = append(probs, "email is not valid")
	}
	if len(probs) > 0 {
		return fmt.Errorf("%w: %s", ErrInvalid, strings.Join(probs, "; "))
	}
	return nil
}

// newID returns 16 random hex characters (64 bits): plenty for a demo's ids.
func newID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
