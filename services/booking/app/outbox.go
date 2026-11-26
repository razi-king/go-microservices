package app

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/retry"
	"github.com/razi-king/go-microservices/pkg/trace"
)

// Relay moves events from the outbox to Kafka.
//
// LOOP: every `interval`, take up to `batch` oldest entries, publish them in
// ONE call, and on success mark them published. On failure (Kafka down) wait
// with exponential backoff and try the SAME entries again. Nothing is lost,
// and order is kept, because entries only leave the outbox after success.
//
// The price: if publishing succeeded but we crashed before MarkPublished, the
// same events go out again after restart. That is AT-LEAST-ONCE delivery, and
// it is why notification-service de-duplicates by event id.
type Relay struct {
	store     *Store
	pub       events.Publisher
	tracer    *trace.Tracer
	interval  time.Duration
	batch     int
	backoff   retry.Policy
	Published atomic.Int64
	Failures  atomic.Int64
}

func NewRelay(s *Store, p events.Publisher, t *trace.Tracer) *Relay {
	return &Relay{store: s, pub: p, tracer: t, interval: 200 * time.Millisecond, batch: 100,
		backoff: retry.Policy{BaseDelay: 200 * time.Millisecond, MaxDelay: 10 * time.Second}}
}

// Run loops until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	failures := 0
	for {
		wait := r.interval
		if err := r.flush(ctx); err != nil {
			failures++
			r.Failures.Add(1)
			wait = r.backoff.Backoff(min(failures, 10)) // back off more after each consecutive failure
			slog.Warn("outbox publish failed; will retry", "err", err, "pending", r.store.OutboxLen(), "retryIn", wait)
		} else {
			failures = 0
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// flush publishes one batch. Exported behaviour is tested through Run/flush.
func (r *Relay) flush(ctx context.Context) error {
	pending := r.store.Pending(r.batch)
	if len(pending) == 0 {
		return nil
	}
	msgs := make([]events.Message, 0, len(pending))
	for _, p := range pending {
		m, err := p.Event.Encode()
		if err != nil {
			return err
		}
		// Continue the ORIGINAL request's trace: the PRODUCER span becomes a
		// child of the HTTP request that created the booking.
		pctx := ctx
		if c, ok := trace.Parse(p.Traceparent); ok {
			pctx = trace.WithRemote(ctx, c)
		}
		sctx, span := r.tracer.Start(pctx, "publish "+p.Event.Type, trace.Producer)
		span.SetTag("booking.id", p.Event.BookingID)
		trace.Inject(sctx, m.Headers)
		span.End()
		msgs = append(msgs, m)
	}
	if err := r.pub.Publish(ctx, events.TopicBookings, msgs...); err != nil {
		return err
	}
	r.store.MarkPublished(pending[len(pending)-1].Seq)
	r.Published.Add(int64(len(msgs)))
	return nil
}
