// Package runner starts servers and background loops and stops them all
// cleanly on SIGINT/SIGTERM. Every service's main.go would otherwise repeat
// the same 40 lines of boilerplate; writing it once is DRY.
package runner

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Task is anything that runs until ctx is cancelled.
type Task func(ctx context.Context) error

// HTTP turns an http.Server into a Task with graceful shutdown.
func HTTP(srv *http.Server) Task {
	return func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() { errc <- srv.ListenAndServe() }()
		select {
		case err := <-errc:
			return err // failed to start (port in use, ...)
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			return srv.Shutdown(shutdownCtx) // finish in-flight requests
		}
	}
}

// Run starts every task and waits. When a signal arrives, or any task fails,
// the shared context is cancelled so ALL tasks stop, and Run returns the
// first error.
func Run(tasks ...Task) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		once     sync.Once
		firstErr error
	)
	for _, t := range tasks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := t(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, context.Canceled) {
				once.Do(func() { firstErr = err }) // keep only the first error
				cancel()                           // one failure stops everyone
			}
		}()
	}
	<-ctx.Done()
	slog.Info("shutting down")
	wg.Wait()
	return firstErr
}

// Env reads an environment variable with a default.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Logger installs a JSON logger tagged with the service name, so logs from
// all services can be searched together ("service":"booking").
func Logger(service string) {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", service))
}
