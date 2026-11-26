// Package events defines the messages services exchange through Kafka, and a
// small interface over the message broker so services do not depend on Kafka
// directly (Dependency Inversion): tests use the in-memory Bus, production
// uses KafkaBus, and the services cannot tell the difference.
package events

import (
	"context"
	"encoding/json"
	"time"
)

// Topic names. Kept here so producer and consumer cannot disagree on spelling (DRY).
const (
	TopicBookings    = "booking-events"
	TopicBookingsDLQ = "booking-events.dlq" // DEAD-LETTER topic: messages that failed every retry
)

// Event types.
const (
	TypeBookingConfirmed = "booking.confirmed"
	TypeBookingCancelled = "booking.cancelled"
)

// Event is the ENVELOPE every booking event is wrapped in.
//
// ID makes consumers idempotent (they remember processed ids). Version lets
// the schema evolve: a consumer that sees Version 2 knows new fields may be
// present. OccurredAt is when it happened, not when it was delivered.
type Event struct {
	ID         string    `json:"id"`
	Type       string    `json:"type"`
	Version    int       `json:"version"`
	OccurredAt time.Time `json:"occurredAt"`
	BookingID  string    `json:"bookingId"`
	FlightID   string    `json:"flightId"`
	Seats      int       `json:"seats"`
	Email      string    `json:"email"`
}

// Encode turns an event into a broker message. The KEY is the booking id:
// Kafka sends all messages with the same key to the same partition, so the
// events of ONE booking (confirmed, then cancelled) are always consumed in
// the order they were produced.
func (e Event) Encode() (Message, error) {
	b, err := json.Marshal(e)
	return Message{Key: e.BookingID, Value: b, Headers: map[string]string{"type": e.Type}}, err
}

// Decode is the inverse of Encode.
func Decode(m Message) (Event, error) {
	var e Event
	err := json.Unmarshal(m.Value, &e)
	return e, err
}

// Message is one broker record.
type Message struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

// Publisher sends messages.
type Publisher interface {
	Publish(ctx context.Context, topic string, msgs ...Message) error
}

// Handler processes one message. Returning an error means "not processed".
type Handler func(ctx context.Context, m Message) error

// Subscriber delivers messages from a topic to a handler, as part of a
// consumer GROUP: every group gets every message once; inside a group the
// work is shared between instances. Run blocks until ctx is cancelled.
type Subscriber interface {
	Subscribe(ctx context.Context, topic, group string, h Handler) error
}
