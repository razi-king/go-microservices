// Command allinone runs booking, inventory and notification in ONE container,
// for hosts that give one container per service on their free plan (Render).
//
// Why a launcher instead of merging the three mains: each service stays its own
// binary with its own process, ports and failure, exactly as in Kubernetes. They
// still talk gRPC and Kafka to each other; only the network hop becomes loopback.
//
// The launcher also owns the single public port:
//
//	/                   a page explaining how to try the system
//	/notifications/...  notification-service (metrics, health)
//	everything else     booking-service (the public API)
//
// If any service exits, the launcher stops the others and exits non-zero so the
// platform restarts the whole set: half a system is worse than a restart.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// child is one service process and the settings it gets on top of the container's env.
type child struct {
	name string
	bin  string
	env  []string
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "allinone"))
	dir := env("BIN_DIR", "/")
	children := []child{
		{"inventory", dir + "inventory", []string{"GRPC_PORT=9090"}},
		{"booking", dir + "booking", []string{"PORT=8080", "INVENTORY_ADDR=127.0.0.1:9090"}},
		{"notification", dir + "notification", []string{"PORT=8081"}},
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	exited := make(chan string, len(children))
	var procs []*exec.Cmd
	for _, c := range children {
		cmd := exec.Command(c.bin)
		// later entries win, so a child's own PORT overrides the container's PORT
		cmd.Env = append(os.Environ(), c.env...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			slog.Error("start", "child", c.name, "err", err)
			os.Exit(1)
		}
		procs = append(procs, cmd)
		go func(name string, cmd *exec.Cmd) {
			err := cmd.Wait()
			slog.Error("child exited", "child", name, "err", err)
			exited <- name
		}(c.name, cmd)
	}

	srv := &http.Server{Addr: ":" + env("PORT", "10000"), Handler: routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		slog.Info("public port", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen", "err", err)
			exited <- "launcher"
		}
	}()

	code, gone := 0, 0
	select {
	case <-ctx.Done(): // platform asked us to stop
	case name := <-exited:
		slog.Error("a service stopped; stopping the rest", "child", name)
		code, gone = 1, 1
	}
	shutdown(srv, procs, exited, len(procs)-gone)
	os.Exit(code)
}

// routes sends each request to the right service on loopback.
func routes() http.Handler {
	booking := proxy("http://127.0.0.1:8080")
	notification := proxy("http://127.0.0.1:8081")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", home)
	mux.Handle("/notifications/", http.StripPrefix("/notifications", notification))
	mux.Handle("/", booking)
	return mux
}

func proxy(target string) http.Handler {
	u, _ := url.Parse(target)
	p := httputil.NewSingleHostReverseProxy(u)
	p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		// a service still starting answers "connection refused": say so plainly
		slog.Warn("proxy", "target", target, "err", err)
		http.Error(w, `{"error":"service starting, try again in a few seconds"}`, http.StatusBadGateway)
	}
	return p
}

// shutdown gives every service SIGTERM so each drains (booking flushes its outbox),
// then returns as soon as all have exited, or after 10 s at most.
// running counts the children still alive (the exit watcher goroutines report each
// exit on the channel, so counting messages avoids reading process state across goroutines).
func shutdown(srv *http.Server, procs []*exec.Cmd, exited <-chan string, running int) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	for _, p := range procs {
		_ = p.Process.Signal(syscall.SIGTERM) // an already-exited child just returns an error
	}
	for ; running > 0; running-- {
		select {
		case <-exited:
		case <-ctx.Done():
			return
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func home(w http.ResponseWriter, r *http.Request) {
	base := "https://" + r.Host
	if r.TLS == nil && r.Header.Get("X-Forwarded-Proto") == "" {
		base = "http://" + r.Host
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, strings.ReplaceAll(homeHTML, "{{BASE}}", base))
}

const homeHTML = `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Go Microservices · live demo</title>
<style>body{font:16px/1.6 system-ui,sans-serif;max-width:780px;margin:40px auto;padding:0 20px;background:#0b0d1a;color:#e8ecff}
code,pre{font-family:ui-monospace,monospace;background:#151936;border-radius:6px}pre{padding:14px;overflow-x:auto}code{padding:2px 6px}a{color:#5ef0ff}h1{margin-bottom:0}p.s{color:#9aa3d0;margin-top:4px}</style>
<h1>Go Microservices</h1><p class="s">booking · inventory · notification — gRPC between services, events over Kafka (Aiven)</p>
<p>A booking goes through all three: booking-service reserves seats in inventory-service over <b>gRPC</b>,
saves the booking and its event together (<b>transactional outbox</b>), a relay publishes the event to <b>Kafka</b>,
and notification-service consumes it with retries, de-duplication and a dead-letter topic.</p>
<p>1. Seats left on a flight: <a href="{{BASE}}/api/v1/flights/QP-1102/availability">/api/v1/flights/QP-1102/availability</a></p>
<p>2. Book two seats:</p>
<pre>curl -X POST {{BASE}}/api/v1/bookings \
  -d '{"flightId":"QP-1102","seats":2,"email":"you@example.com"}'</pre>
<p>3. Check availability again (12 seats in total, so book until it says no), then watch the consumer:
<a href="{{BASE}}/notifications/metrics">/notifications/metrics</a> (processed, duplicates, dead-lettered).</p>
<p>Booking outbox and relay counters: <a href="{{BASE}}/metrics">/metrics</a> · Code:
<a href="https://github.com/razi-king/go-microservices">github.com/razi-king/go-microservices</a></p>
<p class="s">Runs on a free server that sleeps when idle: the first request can take up to a minute.</p>`
