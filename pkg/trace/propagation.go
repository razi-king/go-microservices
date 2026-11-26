package trace

import (
	"context"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Header is the W3C header name. gRPC metadata keys must be lower case.
const Header = "traceparent"

// ── HTTP ─────────────────────────────────────────────────────────────────────

// HTTPMiddleware starts a SERVER span per request, continuing the caller's
// trace if a traceparent header was sent, and echoes the trace id back in
// "X-Trace-Id" so a user can quote it in a bug report.
func (t *Tracer) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if c, ok := Parse(r.Header.Get(Header)); ok {
			ctx = WithRemote(ctx, c)
		}
		ctx, span := t.Start(ctx, r.Method+" "+r.URL.Path, Server)
		defer span.End()
		span.SetTag("http.method", r.Method)
		span.SetTag("http.path", r.URL.Path)
		w.Header().Set("X-Trace-Id", span.Context.TraceID.String())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ── gRPC ─────────────────────────────────────────────────────────────────────
//
// INTERCEPTORS are gRPC's middleware: functions that wrap every call. One
// interceptor here = tracing for EVERY method, now and in future, without
// touching any handler (Open/Closed principle).

// UnaryServerInterceptor continues the trace from incoming metadata.
func (t *Tracer) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if v := md.Get(Header); len(v) > 0 {
				if c, ok := Parse(v[0]); ok {
					ctx = WithRemote(ctx, c)
				}
			}
		}
		ctx, span := t.Start(ctx, info.FullMethod, Server)
		defer span.End()
		resp, err := handler(ctx, req)
		if err != nil {
			span.SetTag("grpc.code", status.Code(err).String())
			span.SetError(err)
		}
		return resp, err
	}
}

// UnaryClientInterceptor starts a CLIENT span and sends its context along.
func (t *Tracer) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := t.Start(ctx, method, Client)
		defer span.End()
		ctx = metadata.AppendToOutgoingContext(ctx, Header, span.Context.Traceparent())
		err := invoker(ctx, method, req, reply, cc, opts...)
		span.SetError(err)
		return err
	}
}

// ── Messages (Kafka headers) ─────────────────────────────────────────────────

// Inject writes the current span context into a message's headers.
func Inject(ctx context.Context, headers map[string]string) {
	if c, ok := FromContext(ctx); ok && c.IsValid() {
		headers[Header] = c.Traceparent()
	}
}

// Extract continues a trace from a message's headers.
func Extract(ctx context.Context, headers map[string]string) context.Context {
	if c, ok := Parse(headers[Header]); ok {
		return WithRemote(ctx, c)
	}
	return ctx
}
