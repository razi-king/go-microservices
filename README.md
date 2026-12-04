# 🧩 Go Microservices: gRPC · Kafka · Kubernetes

[![CI](https://github.com/razi-king/go-microservices/actions/workflows/ci.yml/badge.svg)](https://github.com/razi-king/go-microservices/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)
![gRPC](https://img.shields.io/badge/gRPC-protobuf-244c5a)
![Kafka](https://img.shields.io/badge/Kafka-events-231F20?logo=apachekafka)
![Kubernetes](https://img.shields.io/badge/Kubernetes-kind%20in%20CI-326CE5?logo=kubernetes&logoColor=white)

A flight booking system split into three Go services, built around the hard parts of microservices: calls that fail, events that get lost or duplicated, and requests you need to follow across processes. CI deploys the whole thing to a real Kubernetes cluster (kind) and to Docker Compose with real Kafka and Jaeger on every push.

```
            HTTP                      gRPC (idempotent, retried, deadline)
client ───────────────► booking ─────────────────────────────► inventory
                          │  outbox (same atomic write as the booking)
                          ▼
                     outbox relay ──► Kafka "booking-events" ──► notification ──► email
                                                                  │ dedupe by event id
                                                                  │ retry with backoff
                                                                  └► "booking-events.dlq"
          one W3C traceparent follows the request through HTTP → gRPC → Kafka → Jaeger
```

| Service | Role | Interfaces |
|---|---|---|
| `booking` | public API, saga with compensation, transactional outbox | HTTP :8080, gRPC client, Kafka producer |
| `inventory` | owns seat counts; idempotent `ReserveSeats` | gRPC :9090 (+ health, reflection) |
| `notification` | sends confirmations | Kafka consumer group, DLQ, HTTP :8081 metrics |

## What the tests prove

The in-process end-to-end suite (`test/e2e`) wires all three real services together (gRPC over `bufconn`, an in-memory bus for Kafka):

- **Lost response, safe retry:** inventory reserves seats but the reply is dropped. booking retries and seats are reserved **once**, because the call is idempotent per reservation id.
- **Kafka outage:** bookings keep succeeding; events wait in the outbox and are all delivered when the broker returns.
- **Duplicate delivery:** the same event delivered twice sends **one** email.
- **Poison message / permanent failure:** goes to the dead-letter topic with the reason, and the consumer keeps going.
- **Tracing:** HTTP server, gRPC client, gRPC server, producer and consumer spans all share **one trace id**.

## Run

```bash
docker compose up --build      # Kafka, Jaeger, 3 services
curl -X POST localhost:8080/api/v1/bookings -d '{"flightId":"6E-2031","seats":2,"email":"you@example.com"}'
curl localhost:8081/metrics    # processed / duplicates / deadLettered
open http://localhost:16686    # Jaeger: one trace across all services

kubectl apply -k deploy/k8s    # any cluster (images: go-microservices/<svc>:dev)
go test -race ./...            # all tests, no Docker needed
```

## Layout

```
proto/inventory/v1/     the gRPC contract (.proto)        gen/  generated Go code
pkg/trace               W3C trace context, spans, HTTP/gRPC/Kafka propagation, Zipkin exporter
pkg/events              event envelope, Publisher/Subscriber interfaces, Kafka + in-memory bus
pkg/retry               exponential backoff with full jitter
pkg/dedupe              bounded LRU set of processed event ids
pkg/runner              graceful start/stop for every service
services/<name>/        cmd/ (main) and app/ (logic) per service
test/e2e                all services in one process
deploy/k8s              Kustomize: Deployments, Services, probes, limits, ConfigMap
```

---
Built by **Razi King** · Go backend engineer in travel tech · see also [flight-search-aggregator](https://github.com/razi-king/flight-search-aggregator) and [booking-engine](https://github.com/razi-king/booking-engine)

## Run it live on one free container (Render + Aiven Kafka)

Free hosts give one container per service, and Kafka isn't on Render's free plan, so the live demo uses:

- **`Dockerfile.allinone`**: builds the three services plus `cmd/allinone`, a small launcher. Each service is still
  its own process; booking calls inventory over gRPC on loopback, and the launcher exposes one public port
  (`/` landing page, `/notifications/*` → notification-service, everything else → booking-service). If any service
  dies, the launcher stops the rest and exits so the platform restarts the set.
- **Aiven's free Kafka** over TLS + SASL/SCRAM. `pkg/events/security.go` reads it from the environment, so the same
  code still runs plaintext against the local broker:

| Variable | Example |
|---|---|
| `KAFKA_BROKERS` | `my-kafka-razi.l.aivencloud.com:12345` (the SASL port) |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | `avnadmin` / … |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` (default), `SCRAM-SHA-512` or `PLAIN` |
| `KAFKA_CA_CERT` | the service's CA certificate, PEM text |

Aiven's free tier disables topic auto-creation, so create `booking-events` and `booking-events.dlq` first.

