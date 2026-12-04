// Command booking runs booking-service: HTTP on :8080, gRPC client to
// inventory, Kafka producer through the outbox relay.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	inventoryv1 "github.com/razi-king/go-microservices/gen/inventory/v1"
	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/runner"
	"github.com/razi-king/go-microservices/pkg/trace"
	"github.com/razi-king/go-microservices/services/booking/app"
)

func main() {
	runner.Logger("booking")
	tracer, closeTracer := trace.FromEnv("booking")
	defer closeTracer()

	// gRPC CONNECTION to inventory. NewClient does not dial yet; it connects
	// lazily and RECONNECTS by itself if inventory restarts. One connection is
	// shared by all requests (HTTP/2 multiplexes many calls over it).
	// insecure = no TLS: fine inside a private cluster network; production
	// would use mTLS, usually via a service mesh.
	conn, err := grpc.NewClient(runner.Env("INVENTORY_ADDR", "localhost:9090"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(tracer.UnaryClientInterceptor()))
	if err != nil {
		slog.Error("grpc client", "err", err)
		os.Exit(1)
	}
	defer conn.Close()

	// plaintext locally; TLS + SASL when KAFKA_SASL_* / KAFKA_CA_CERT are set (managed Kafka)
	sec, err := events.SecurityFromEnv()
	if err != nil {
		slog.Error("kafka security settings", "err", err)
		os.Exit(1)
	}
	bus := events.NewKafka(strings.Split(runner.Env("KAFKA_BROKERS", "localhost:9092"), ","), sec)
	defer bus.Close()

	store := app.NewStore()
	svc := app.NewService(store, app.NewGRPCInventory(inventoryv1.NewInventoryServiceClient(conn)), nil)
	relay := app.NewRelay(store, bus, tracer)
	metrics := func() map[string]any {
		return map[string]any{"outboxPending": store.OutboxLen(), "published": relay.Published.Load(), "publishFailures": relay.Failures.Load()}
	}

	srv := &http.Server{
		Addr:              ":" + runner.Env("PORT", "8080"),
		Handler:           tracer.HTTPMiddleware(app.NewHandler(svc, metrics).Routes()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	slog.Info("http listening", "addr", srv.Addr)
	if err := runner.Run(runner.HTTP(srv), relay.Run); err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}
