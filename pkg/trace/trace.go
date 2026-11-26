// Package trace is a small distributed-tracing library.
//
// WHAT IS A TRACE? One user request becomes work in several services. A TRACE
// is the whole journey; a SPAN is one step of it (an HTTP handler, a gRPC
// call, processing one Kafka message). Every span carries:
//   - the trace id (same for every span of the journey, 16 random bytes)
//   - its own span id (8 random bytes)
//   - its parent's span id (which step started this one)
//
// Jaeger collects spans from every service and draws them as a timeline.
//
// HOW DOES THE ID TRAVEL BETWEEN SERVICES? In a header called `traceparent`,
// defined by the W3C Trace Context standard:
//
//	traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
//	             ^^ ^^^^^^^^^^^^ trace id ^^^^^^^^^^^^ ^^ span id ^^^^ ^^ flags
//
// WHY WRITE IT INSTEAD OF USING OPENTELEMETRY? OpenTelemetry (OTel) is the
// industry standard and the right choice in a company. Here, writing ~200
// lines shows exactly what OTel does under the hood. The wire format is the
// same W3C header and spans are exported in Zipkin format, which Jaeger
// accepts, so swapping in OTel later changes no other service.
package trace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

// TraceID and SpanID are fixed-size byte arrays: comparable with ==, no allocation.
type (
	TraceID [16]byte
	SpanID  [8]byte
)

func (t TraceID) String() string { return hex.EncodeToString(t[:]) }
func (s SpanID) String() string  { return hex.EncodeToString(s[:]) }

// SpanContext is the part of a span that crosses process boundaries.
type SpanContext struct {
	TraceID TraceID
	SpanID  SpanID
}

// IsValid reports whether the context has a non-zero trace id.
func (c SpanContext) IsValid() bool { return c.TraceID != TraceID{} }

// Traceparent formats the W3C header value. Flags "01" = sampled.
func (c SpanContext) Traceparent() string {
	return "00-" + c.TraceID.String() + "-" + c.SpanID.String() + "-01"
}

// Parse reads a traceparent header. Returns ok=false for anything malformed:
// a bad header from a client must never break the request, we just start a new trace.
func Parse(h string) (SpanContext, bool) {
	parts := strings.Split(strings.TrimSpace(h), "-")
	if len(parts) != 4 || parts[0] != "00" || len(parts[1]) != 32 || len(parts[2]) != 16 {
		return SpanContext{}, false
	}
	var c SpanContext
	if _, err := hex.Decode(c.TraceID[:], []byte(parts[1])); err != nil {
		return SpanContext{}, false
	}
	if _, err := hex.Decode(c.SpanID[:], []byte(parts[2])); err != nil {
		return SpanContext{}, false
	}
	return c, c.IsValid()
}

// Kind says what role a span plays; Jaeger shows it.
type Kind string

const (
	Server   Kind = "SERVER"   // handling an incoming request
	Client   Kind = "CLIENT"   // making an outgoing call
	Producer Kind = "PRODUCER" // publishing a message
	Consumer Kind = "CONSUMER" // processing a message
	Internal Kind = "INTERNAL" // a step inside one service
)

// Span is one timed step.
type Span struct {
	Name     string
	Kind     Kind
	Context  SpanContext
	ParentID SpanID // zero = this is the first span of the trace (the "root")
	Start    time.Time
	Duration time.Duration
	Tags     map[string]string
	tracer   *Tracer
}

// SetTag attaches a key/value (e.g. "booking.id") shown in Jaeger.
func (s *Span) SetTag(k, v string) { s.Tags[k] = v }

// SetError marks the span as failed.
func (s *Span) SetError(err error) {
	if err != nil {
		s.Tags["error"] = err.Error()
	}
}

// End stops the clock and hands the span to the exporter.
func (s *Span) End() {
	s.Duration = time.Since(s.Start)
	s.tracer.exporter.Export(s)
}

// Exporter sends finished spans somewhere (Jaeger, the log, a test slice).
type Exporter interface{ Export(*Span) }

// Tracer creates spans for one service.
type Tracer struct {
	service  string
	exporter Exporter
}

// New returns a tracer. exporter may be nil (spans are discarded).
func New(service string, exporter Exporter) *Tracer {
	if exporter == nil {
		exporter = discard{}
	}
	return &Tracer{service: service, exporter: exporter}
}

type discard struct{}

func (discard) Export(*Span) {}

// ctxKey is unexported so no other package can overwrite our context value.
type ctxKey struct{}

// FromContext returns the current span context, if any.
func FromContext(ctx context.Context) (SpanContext, bool) {
	c, ok := ctx.Value(ctxKey{}).(SpanContext)
	return c, ok
}

// WithRemote puts a span context received from ANOTHER service into ctx, so
// the next Start becomes its child.
func WithRemote(ctx context.Context, c SpanContext) context.Context {
	return context.WithValue(ctx, ctxKey{}, c)
}

// Start begins a span as a child of whatever span is in ctx (or a new trace).
// The returned ctx carries the new span, so calls made with it become ITS children.
func (t *Tracer) Start(ctx context.Context, name string, kind Kind) (context.Context, *Span) {
	s := &Span{Name: name, Kind: kind, Start: time.Now(), Tags: map[string]string{}, tracer: t}
	if parent, ok := FromContext(ctx); ok && parent.IsValid() {
		s.Context.TraceID = parent.TraceID // same journey
		s.ParentID = parent.SpanID         // ...and this step was started by that one
	} else {
		_, _ = rand.Read(s.Context.TraceID[:]) // first step: a brand-new trace
	}
	_, _ = rand.Read(s.Context.SpanID[:])
	return context.WithValue(ctx, ctxKey{}, s.Context), s
}

// Service returns the service name (used by exporters).
func (t *Tracer) Service() string { return t.service }

// TraceIDFrom is a helper for logs: the current trace id or "".
func TraceIDFrom(ctx context.Context) string {
	if c, ok := FromContext(ctx); ok {
		return c.TraceID.String()
	}
	return ""
}

// String is handy in tests and logs.
func (s *Span) String() string {
	return fmt.Sprintf("%s %s trace=%s span=%s parent=%s", s.Kind, s.Name, s.Context.TraceID, s.Context.SpanID, s.ParentID)
}
