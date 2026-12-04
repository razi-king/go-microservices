// Command notification runs notification-service: a Kafka consumer plus a
// small HTTP server for health checks and metrics on :8081.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/razi-king/go-microservices/pkg/events"
	"github.com/razi-king/go-microservices/pkg/retry"
	"github.com/razi-king/go-microservices/pkg/runner"
	"github.com/razi-king/go-microservices/pkg/trace"
	"github.com/razi-king/go-microservices/services/notification/app"
)

func main() {
	runner.Logger("notification")
	tracer, closeTracer := trace.FromEnv("notification")
	defer closeTracer()

	// plaintext locally; TLS + SASL when KAFKA_SASL_* / KAFKA_CA_CERT are set (managed Kafka)
	sec, err := events.SecurityFromEnv()
	if err != nil {
		slog.Error("kafka security settings", "err", err)
		os.Exit(1)
	}
	bus := events.NewKafka(strings.Split(runner.Env("KAFKA_BROKERS", "localhost:9092"), ","), sec)
	defer bus.Close()

	failRate, _ := strconv.ParseFloat(runner.Env("FAIL_RATE", "0"), 64)
	c := app.NewConsumer(app.LogNotifier{FailRate: failRate}, bus, tracer,
		retry.Policy{Attempts: 4, BaseDelay: 200 * time.Millisecond, MaxDelay: 2 * time.Second})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]int64{"processed": c.Processed.Load(), "duplicates": c.Duplicates.Load(),
			"deadLettered": c.DeadLettered.Load(), "deliveryFailures": c.Failures.Load()})
	})
	srv := &http.Server{Addr: ":" + runner.Env("PORT", "8081"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	// GROUP "notification": run 3 replicas and Kafka splits the partitions
	// between them; each event is handled by exactly one replica.
	consume := func(ctx context.Context) error {
		return bus.Subscribe(ctx, events.TopicBookings, "notification", c.Handle)
	}
	if err := runner.Run(runner.HTTP(srv), consume); err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}
