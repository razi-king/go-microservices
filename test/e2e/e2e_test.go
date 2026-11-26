// Package e2e runs ALL THREE services inside one test process:
//   - inventory's real gRPC server on an in-memory connection (bufconn),
//   - booking's real HTTP handler, gRPC client, outbox and relay,
//   - notification's real consumer,
//   - the in-memory bus standing in for Kafka.
//
// Only the network is fake. This catches mistakes between services (wrong
// error codes, lost trace context, events not flowing) that per-service unit
// tests cannot see, in milliseconds and without Docker.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	inventoryv1 "github.com/razi-king/go-microservices/gen/inventory/v1"
	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/retry"
	"github.com/razi-king/go-microservices/pkg/trace"
	booking "github.com/razi-king/go-microservices/services/booking/app"
	inventory "github.com/razi-king/go-microservices/services/inventory/app"
	notification "github.com/razi-king/go-microservices/services/notification/app"
)

// system is everything wired together.
type system struct {
	api      *httptest.Server
	bus      *events.Bus
	store    *booking.Store
	relay    *booking.Relay
	consumer *notification.Consumer
	notifier *fakeNotifier
	spans    *trace.Recorder
	inv      *inventory.Store
	dropNext atomic.Bool // when set, inventory does the work but the RESPONSE is "lost"
	invDown  atomic.Bool // when set, inventory answers Unavailable without doing anything
}

// fakeNotifier records emails; fail makes it fail the first N calls.
type fakeNotifier struct {
	mu   sync.Mutex
	sent []string
	fail int
}

func (f *fakeNotifier) Notify(_ context.Context, to, subject, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return errors.New("provider down")
	}
	f.sent = append(f.sent, to+": "+subject)
	return nil
}

func (f *fakeNotifier) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

func start(t *testing.T) *system {
	t.Helper()
	s := &system{bus: events.NewBus(), notifier: &fakeNotifier{}, spans: &trace.Recorder{}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// ── inventory-service on bufconn ──
	lis := bufconn.Listen(1 << 20)
	invTracer := trace.New("inventory", s.spans)
	// A chaos interceptor lets tests simulate network trouble.
	chaos := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if s.invDown.Load() {
			return nil, status.Error(codes.Unavailable, "inventory down")
		}
		resp, err := h(ctx, req)
		if s.dropNext.CompareAndSwap(true, false) {
			return nil, status.Error(codes.Unavailable, "response lost") // work DONE, answer lost
		}
		return resp, err
	}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(invTracer.UnaryServerInterceptor(), chaos))
	s.inv = inventory.NewStore(map[string]int{"6E-2031": 10, "QP-1102": 2})
	inventoryv1.RegisterInventoryServiceServer(gs, inventory.NewServer(s.inv))
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	// ── booking-service ──
	bkTracer := trace.New("booking", s.spans)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(bkTracer.UnaryClientInterceptor()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	s.store = booking.NewStore()
	svc := booking.NewService(s.store, booking.NewGRPCInventory(inventoryv1.NewInventoryServiceClient(conn)), nil)
	s.relay = booking.NewRelay(s.store, s.bus, bkTracer)
	go s.relay.Run(ctx)
	s.api = httptest.NewServer(bkTracer.HTTPMiddleware(booking.NewHandler(svc, func() map[string]any { return nil }).Routes()))
	t.Cleanup(s.api.Close)

	// ── notification-service ──
	s.consumer = notification.NewConsumer(s.notifier, s.bus, trace.New("notification", s.spans),
		retry.Policy{Attempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
	go s.bus.Subscribe(ctx, events.TopicBookings, "notification", s.consumer.Handle)
	return s
}

// book is a DRY helper: POST a booking, return status and decoded body.
func (s *system) book(t *testing.T, flight string, seats int) (int, booking.Booking) {
	t.Helper()
	body, _ := json.Marshal(booking.BookRequest{FlightID: flight, Seats: seats, Email: "asha@example.com"})
	resp, err := http.Post(s.api.URL+"/api/v1/bookings", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b booking.Booking
	json.NewDecoder(resp.Body).Decode(&b)
	return resp.StatusCode, b
}

// eventually polls cond until true or 2 s pass (async work needs a moment).
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func available(s *system, flight string) int {
	_, a, _ := s.inv.Availability(flight)
	return a
}

func TestHappyPathAcrossServices(t *testing.T) {
	s := start(t)
	code, b := s.book(t, "6E-2031", 3)
	if code != http.StatusCreated || b.Status != booking.StatusConfirmed {
		t.Fatalf("book: %d %+v", code, b)
	}
	if available(s, "6E-2031") != 7 {
		t.Fatal("inventory should have 7 seats left")
	}
	eventually(t, "confirmation email", func() bool { return s.notifier.count() == 1 })

	// ONE trace id must connect HTTP → gRPC client → gRPC server → publish → consume.
	eventually(t, "all spans recorded", func() bool { return len(s.spans.Snapshot()) >= 5 })
	byKind := map[trace.Kind]*trace.Span{}
	for _, sp := range s.spans.Snapshot() {
		byKind[sp.Kind] = sp
	}
	traceID := byKind[trace.Consumer].Context.TraceID
	for _, k := range []trace.Kind{trace.Server, trace.Client, trace.Producer, trace.Consumer} {
		if byKind[k] == nil || byKind[k].Context.TraceID != traceID {
			t.Fatalf("%s span missing or on a different trace", k)
		}
	}

	// Cancel: seats come back, a cancellation email goes out.
	resp, _ := http.Post(s.api.URL+"/api/v1/bookings/"+b.ID+"/cancel", "application/json", nil)
	if resp.StatusCode != http.StatusOK || available(s, "6E-2031") != 10 {
		t.Fatalf("cancel: %d, available %d", resp.StatusCode, available(s, "6E-2031"))
	}
	eventually(t, "cancellation email", func() bool { return s.notifier.count() == 2 })
}

func TestSoldOutIsNotRetried(t *testing.T) {
	s := start(t)
	if code, _ := s.book(t, "QP-1102", 3); code != http.StatusConflict {
		t.Fatalf("got %d, want 409 sold out", code)
	}
	if code, _ := s.book(t, "XX-999", 1); code != http.StatusNotFound {
		t.Fatalf("unknown flight: %d", code)
	}
}

// THE KEY RETRY TEST: inventory reserves the seats but the response is lost.
// booking-service retries. Because ReserveSeats is idempotent per id, the
// seats must be taken ONCE, not twice.
func TestLostResponseRetryDoesNotDoubleReserve(t *testing.T) {
	s := start(t)
	s.dropNext.Store(true)
	code, _ := s.book(t, "6E-2031", 4)
	if code != http.StatusCreated {
		t.Fatalf("book after lost response: %d", code)
	}
	if got := available(s, "6E-2031"); got != 6 {
		t.Fatalf("available = %d, want 6: the retry reserved twice!", got)
	}
}

func TestInventoryDownGives503(t *testing.T) {
	s := start(t)
	s.invDown.Store(true)
	start := time.Now()
	code, _ := s.book(t, "6E-2031", 1)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", code)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("retries must be bounded")
	}
}

// Kafka is down: bookings still succeed (the outbox holds the events), and
// when Kafka is back every event is delivered.
func TestOutboxSurvivesBrokerOutage(t *testing.T) {
	s := start(t)
	var down atomic.Bool
	down.Store(true)
	s.bus.FailPublishWhen(func(string, events.Message) bool { return down.Load() })
	for i := 0; i < 3; i++ {
		if code, _ := s.book(t, "6E-2031", 1); code != http.StatusCreated {
			t.Fatalf("booking must not fail because Kafka is down: %d", code)
		}
	}
	eventually(t, "relay to notice the outage", func() bool { return s.relay.Failures.Load() > 0 })
	if s.store.OutboxLen() != 3 || s.notifier.count() != 0 {
		t.Fatalf("outbox=%d emails=%d during outage", s.store.OutboxLen(), s.notifier.count())
	}
	down.Store(false) // Kafka recovers
	eventually(t, "all 3 emails after recovery", func() bool { return s.notifier.count() == 3 })
	if s.store.OutboxLen() != 0 {
		t.Fatal("outbox should be empty")
	}
}

// At-least-once delivery means duplicates: the consumer must handle each event once.
func TestDuplicateEventIsSkipped(t *testing.T) {
	s := start(t)
	s.book(t, "6E-2031", 1)
	eventually(t, "first email", func() bool { return s.notifier.count() == 1 })
	m := s.bus.Messages(events.TopicBookings)[0]
	s.bus.Publish(context.Background(), events.TopicBookings, m) // redeliver the same event
	eventually(t, "duplicate noticed", func() bool { return s.consumer.Duplicates.Load() == 1 })
	if s.notifier.count() != 1 {
		t.Fatal("a duplicate event must not send a second email")
	}
}

func TestPoisonAndFailingMessagesGoToDLQ(t *testing.T) {
	s := start(t)
	s.bus.Publish(context.Background(), events.TopicBookings, events.Message{Key: "x", Value: []byte("not json")})
	s.notifier.fail = 100 // provider down for good
	s.book(t, "6E-2031", 1)
	eventually(t, "two dead letters", func() bool { return len(s.bus.Messages(events.TopicBookingsDLQ)) == 2 })
	dl := s.bus.Messages(events.TopicBookingsDLQ)[1]
	if dl.Headers["error"] == "" {
		t.Fatal("dead letters must carry the failure reason")
	}
	// Retries worked: transient failures are retried before giving up.
	s2 := start(t)
	s2.notifier.fail = 2 // fails twice, third attempt succeeds
	s2.book(t, "6E-2031", 1)
	eventually(t, "email after retries", func() bool { return s2.notifier.count() == 1 })
	if len(s2.bus.Messages(events.TopicBookingsDLQ)) != 0 {
		t.Fatal("a message that eventually succeeded must not be dead-lettered")
	}
}
