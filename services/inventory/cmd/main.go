// Command inventory runs inventory-service: a gRPC server on :9090.
package main

import (
	"context"
	"log/slog"
	"net"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	inventoryv1 "github.com/razi-king/go-microservices/gen/inventory/v1"
	"github.com/razi-king/go-microservices/pkg/runner"
	"github.com/razi-king/go-microservices/pkg/trace"
	"github.com/razi-king/go-microservices/services/inventory/app"
)

func main() {
	runner.Logger("inventory")
	tracer, closeTracer := trace.FromEnv("inventory")
	defer closeTracer()

	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(tracer.UnaryServerInterceptor(), logUnary))
	inventoryv1.RegisterInventoryServiceServer(srv, app.NewServer(app.NewStore(app.DefaultFlights())))

	// The standard gRPC HEALTH service: Kubernetes asks it "are you serving?"
	// via a grpc probe, and Docker Compose via grpc_health_probe-style checks.
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	// REFLECTION lets tools like grpcurl list and call methods without the .proto file.
	reflection.Register(srv)

	addr := ":" + runner.Env("GRPC_PORT", "9090")
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	slog.Info("grpc listening", "addr", addr)
	err = runner.Run(func(ctx context.Context) error {
		go func() { <-ctx.Done(); hs.Shutdown(); srv.GracefulStop() }() // stop taking calls, finish running ones
		return srv.Serve(lis)
	})
	if err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}

// logUnary logs every call with its duration and trace id.
func logUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	slog.Info("grpc call", "method", info.FullMethod, "err", err, "trace", trace.TraceIDFrom(ctx))
	return resp, err
}
