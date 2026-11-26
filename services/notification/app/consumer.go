// Package app is notification-service: it reacts to booking events.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"

	"github.com/razi-king/go-microservices/pkg/dedupe"
	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/retry"
	"github.com/razi-king/go-microservices/pkg/trace"
)

// Notifier delivers a message to a person (email, SMS, push...).
// An interface so the consumer logic is tested without sending anything.
type Notifier interface {
	Notify(ctx context.Context, to, subject, body string) error
}

// LogNotifier "sends" by logging. FailRate simulates a flaky email provider
// so you can watch retries and the dead-letter topic in the demo.
type LogNotifier struct{ FailRate float64 }

var errProvider = errors.New("email provider timeout")

func (n LogNotifier) Notify(_ context.Context, to, subject, body string) error {
	if rand.Float64() < n.FailRate {
		return errProvider
	}
	slog.Info("EMAIL SENT", "to", to, "subject", subject, "body", body)
	return nil
}

// Consumer processes booking events.
//
// THREE SAFETY NETS:
//  1. DEDUPE: skip event ids already handled (Kafka is at-least-once).
//  2. RETRY with backoff for transient failures (provider timeout).
//  3. DEAD-LETTER QUEUE: if every retry fails, park the message on a separate
//     topic and MOVE ON. Without a DLQ, one permanently broken message (a
//     "poison pill") would be retried forever and block every message behind
//     it in the partition. The DLQ keeps the line moving and keeps the failure
//     for a human or a repair job to look at later.
type Consumer struct {
	notifier Notifier
	dlq      events.Publisher
	seen     *dedupe.Set
	policy   retry.Policy
	tracer   *trace.Tracer

	Processed, Duplicates, DeadLettered, Failures atomic.Int64
}

func NewConsumer(n Notifier, dlq events.Publisher, t *trace.Tracer, policy retry.Policy) *Consumer {
	return &Consumer{notifier: n, dlq: dlq, seen: dedupe.New(10_000), policy: policy, tracer: t}
}

// Handle is an events.Handler.
func (c *Consumer) Handle(ctx context.Context, m events.Message) error {
	ctx, span := c.tracer.Start(trace.Extract(ctx, m.Headers), "consume "+m.Headers["type"], trace.Consumer)
	defer span.End()

	e, err := events.Decode(m)
	if err != nil {
		// Unparseable = will NEVER succeed. Straight to the DLQ, no retries.
		span.SetError(err)
		return c.deadLetter(ctx, m, fmt.Errorf("decode: %w", err))
	}
	span.SetTag("booking.id", e.BookingID)
	if c.seen.Seen(e.ID) {
		c.Duplicates.Add(1)
		span.SetTag("duplicate", "true")
		slog.Info("duplicate event skipped", "event", e.ID, "booking", e.BookingID)
		return nil // already done: acknowledge without doing it again
	}

	subject, body := render(e)
	err = c.policy.Do(ctx, func(ctx context.Context) error {
		err := c.notifier.Notify(ctx, e.Email, subject, body)
		if err != nil {
			c.Failures.Add(1)
		}
		return err
	})
	if err != nil {
		span.SetError(err)
		return c.deadLetter(ctx, m, err)
	}
	c.seen.Add(e.ID) // remember ONLY after success
	c.Processed.Add(1)
	return nil
}

// deadLetter parks a message with the reason attached. If even the DLQ write
// fails, return the error so the message is NOT committed and comes back later.
func (c *Consumer) deadLetter(ctx context.Context, m events.Message, cause error) error {
	h := map[string]string{"error": cause.Error(), "original-topic": m.Topic}
	for k, v := range m.Headers {
		h[k] = v
	}
	if err := c.dlq.Publish(ctx, events.TopicBookingsDLQ, events.Message{Key: m.Key, Value: m.Value, Headers: h}); err != nil {
		return fmt.Errorf("dead-letter failed: %w", err)
	}
	c.DeadLettered.Add(1)
	slog.Error("message dead-lettered", "key", m.Key, "cause", cause)
	return nil
}

// render builds the email for an event.
func render(e events.Event) (subject, body string) {
	switch e.Type {
	case events.TypeBookingCancelled:
		return "Your booking " + e.BookingID + " is cancelled",
			fmt.Sprintf("Your %d seat(s) on %s were released.", e.Seats, e.FlightID)
	default:
		return "Booking confirmed: " + e.FlightID,
			fmt.Sprintf("Booking %s: %d seat(s) on %s are confirmed.", e.BookingID, e.Seats, e.FlightID)
	}
}
