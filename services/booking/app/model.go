// Package app is booking-service: the public HTTP API for bookings.
package app

import (
	"errors"
	"time"

	"github.com/razi-king/go-microservices/pkg/events"
)

// Status of a booking.
type Status string

const (
	StatusConfirmed Status = "confirmed"
	StatusCancelled Status = "cancelled"
)

// Booking is this service's own record. Inventory keeps its own data; the
// only link between the two is the id (booking id = reservation id).
type Booking struct {
	ID        string    `json:"id"`
	FlightID  string    `json:"flightId"`
	Seats     int       `json:"seats"`
	Email     string    `json:"email"`
	Status    Status    `json:"status"`
	CreatedAt time.Time `json:"createdAt"`
}

// OutboxEntry is an event waiting to be published to Kafka.
type OutboxEntry struct {
	Seq         int64 // position in the outbox: publishing order
	Event       events.Event
	Traceparent string // the trace that created it, so the trace continues into Kafka
}

// Errors the HTTP layer maps to status codes.
var (
	ErrNotFound         = errors.New("booking not found")
	ErrInvalid          = errors.New("invalid request")
	ErrSoldOut          = errors.New("not enough seats left")
	ErrUnknownFlight    = errors.New("unknown flight")
	ErrAlreadyCancelled = errors.New("booking already cancelled")
	ErrInventoryDown    = errors.New("inventory service unavailable, please retry")
)
