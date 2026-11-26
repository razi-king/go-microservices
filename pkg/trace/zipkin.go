package trace

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"
)

// ZipkinExporter batches spans and POSTs them to a Zipkin-compatible endpoint
// (Jaeger listens for this format on port 9411 at /api/v2/spans).
//
// DESIGN: a BOUNDED BUFFER (channel of capacity 1024) between the request path
// and the network. Export never blocks a user request: if the buffer is full
// (Jaeger is down or slow), the span is DROPPED and counted. Tracing is a
// diagnostic; it must never slow down or break the real work. A background
// goroutine drains the buffer and sends spans in BATCHES (up to 100, or every
// second), because one HTTP request per span would be far too chatty.
type ZipkinExporter struct {
	url     string
	service string
	queue   chan *Span
	client  *http.Client
	mu      sync.Mutex
	dropped int
	done    chan struct{}
}

// NewZipkin starts the background sender. Call Close on shutdown to flush.
func NewZipkin(url, service string) *ZipkinExporter {
	z := &ZipkinExporter{url: url, service: service, queue: make(chan *Span, 1024),
		client: &http.Client{Timeout: 3 * time.Second}, done: make(chan struct{})}
	go z.loop()
	return z
}

// Export enqueues without blocking (select with default = "try, else give up").
func (z *ZipkinExporter) Export(s *Span) {
	select {
	case z.queue <- s:
	default:
		z.mu.Lock()
		z.dropped++
		z.mu.Unlock()
	}
}

// Close flushes queued spans and stops the sender.
func (z *ZipkinExporter) Close() {
	close(z.queue)
	<-z.done
}

func (z *ZipkinExporter) loop() {
	defer close(z.done)
	batch := make([]*Span, 0, 100)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case s, ok := <-z.queue:
			if !ok { // queue closed: flush what we have and exit
				z.send(batch)
				return
			}
			if batch = append(batch, s); len(batch) == cap(batch) {
				z.send(batch)
				batch = batch[:0] // reuse the same backing array
			}
		case <-tick.C:
			z.send(batch)
			batch = batch[:0]
		}
	}
}

// zipkinSpan is the JSON shape of Zipkin API v2.
type zipkinSpan struct {
	TraceID       string            `json:"traceId"`
	ID            string            `json:"id"`
	ParentID      string            `json:"parentId,omitempty"`
	Name          string            `json:"name"`
	Kind          string            `json:"kind,omitempty"`
	Timestamp     int64             `json:"timestamp"` // microseconds since 1970
	Duration      int64             `json:"duration"`  // microseconds
	LocalEndpoint map[string]string `json:"localEndpoint"`
	Tags          map[string]string `json:"tags,omitempty"`
}

func (z *ZipkinExporter) send(batch []*Span) {
	if len(batch) == 0 {
		return
	}
	out := make([]zipkinSpan, 0, len(batch))
	for _, s := range batch {
		zs := zipkinSpan{TraceID: s.Context.TraceID.String(), ID: s.Context.SpanID.String(), Name: s.Name,
			Timestamp: s.Start.UnixMicro(), Duration: max(s.Duration.Microseconds(), 1),
			LocalEndpoint: map[string]string{"serviceName": z.service}, Tags: s.Tags}
		if s.Kind != Internal {
			zs.Kind = string(s.Kind)
		}
		if s.ParentID != (SpanID{}) {
			zs.ParentID = s.ParentID.String()
		}
		out = append(out, zs)
	}
	body, _ := json.Marshal(out)
	resp, err := z.client.Post(z.url, "application/json", bytes.NewReader(body))
	if err != nil {
		slog.Debug("span export failed", "err", err) // debug: Jaeger being down is not an incident
		return
	}
	resp.Body.Close()
}

// LogExporter writes spans to the log (used when no Jaeger is configured).
type LogExporter struct{}

func (LogExporter) Export(s *Span) {
	slog.Debug("span", "name", s.Name, "kind", s.Kind, "trace", s.Context.TraceID.String(),
		"span", s.Context.SpanID.String(), "parent", s.ParentID.String(), "ms", s.Duration.Milliseconds())
}

// Recorder keeps spans in memory, for tests.
type Recorder struct {
	mu    sync.Mutex
	Spans []*Span
}

func (r *Recorder) Export(s *Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Spans = append(r.Spans, s)
}

// Snapshot returns a copy of the recorded spans.
func (r *Recorder) Snapshot() []*Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*Span(nil), r.Spans...)
}

// FromEnv builds a service's tracer: Jaeger (Zipkin format) when ZIPKIN_URL is
// set, otherwise the debug log. Every main.go calls this one function (DRY).
// The returned func flushes buffered spans; call it on shutdown.
func FromEnv(service string) (*Tracer, func()) {
	if url := os.Getenv("ZIPKIN_URL"); url != "" {
		z := NewZipkin(url, service)
		return New(service, z), z.Close
	}
	return New(service, LogExporter{}), func() {}
}
