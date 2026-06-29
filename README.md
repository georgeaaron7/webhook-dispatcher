# Fault-Tolerant Webhook Dispatcher

An asynchronous message delivery system built in Go that accepts JSON payloads and reliably forwards them to external third-party servers, surviving network drops and server outages.

## Architecture

```
Client → POST /webhooks → 202 Accepted
              ↓
         Redis Queue (LPUSH/BRPOP)
              ↓
     Worker Pool (50 goroutines)
       ↓ BRPOP ↓
   HTTP POST to destination
     ├─ 2xx → metrics(success)
     ├─ 5xx/timeout → exponential backoff (2s, 4s, 8s, 16s, 32s)
     └─ 5 failures → Dead Letter Queue (Redis)
```

## Tech Stack

- **Go** — Goroutines, channels, `sync.WaitGroup`, `context.Context`
- **Redis** — Durable queue + dead letter queue
- **Prometheus** — Metrics collection
- **Grafana** — Dashboards and visualization
- **Docker Compose** — One-command deployment
- **k6** — Load testing

## Key Features

| Feature | Implementation |
|---|---|
| Async ingestion | POST returns 202 immediately, work done in background |
| Worker pool | 50 concurrent goroutines consuming from Redis |
| Exponential backoff | 2s × 2^attempt (2s, 4s, 8s, 16s, 32s) |
| Dead letter queue | After 5 failed attempts → Redis DLQ for auditing |
| Graceful shutdown | `context.Context` cancellation drains in-flight work |
| Observability | Prometheus metrics + pre-built Grafana dashboard |

## Quick Start

```bash
# Start all services
docker compose up --build

# Ingest a webhook
curl -X POST http://localhost:8080/webhooks \
  -H "Content-Type: application/json" \
  -d '{"url": "https://httpbin.org/post", "payload": {"event": "test"}}'

# Check health
curl http://localhost:8080/health

# View dead letter queue
curl http://localhost:8080/dlq

# View metrics
curl http://localhost:8080/metrics
```

## Services

| Service | Port | Description |
|---|---|---|
| App | 8080 | Go webhook dispatcher |
| Redis | 6379 | Queue + DLQ storage |
| Prometheus | 9090 | Metrics scraping |
| Grafana | 3000 | Dashboards (admin/admin) |

## Load Testing

```bash
# Install k6: https://k6.io/docs/getting-started/download/
k6 run loadtest/k6_script.js

# Custom target URL
TARGET_URL=http://localhost:8080 k6 run loadtest/k6_script.js
```

The k6 script ramps to 1,500 requests/second and validates p95 latency stays under 500ms.

## Grafana Dashboard

Pre-provisioned at http://localhost:3000 (admin/admin) with panels for:
- Webhook ingestion rate
- Dispatch outcomes (success/fail/DLQ)
- P50/P95/P99 dispatch latency
- Queue depth & DLQ size
- Active workers
- Total counters

## API Endpoints

| Method | Path | Description |
|---|---|---|
| POST | `/webhooks` | Ingest webhook (returns 202) |
| GET | `/metrics` | Prometheus scrape endpoint |
| GET | `/dlq` | List dead letter queue entries |
| GET | `/health` | Health check (Redis connectivity) |

## Project Structure

```
├── cmd/server/main.go              # Entry point, wiring, graceful shutdown
├── internal/
│   ├── api/handler.go              # HTTP handlers
│   ├── worker/
│   │   ├── pool.go                 # Goroutine pool with WaitGroup
│   │   └── dispatcher.go           # HTTP POST + backoff logic
│   ├── queue/redis.go              # Redis queue + DLQ operations
│   ├── model/webhook.go            # Data structures
│   └── metrics/metrics.go          # Prometheus collectors
├── docker-compose.yml
├── Dockerfile
├── prometheus/prometheus.yml
├── grafana/
│   ├── provisioning/               # Auto-provision datasource + dashboard
│   └── dashboards/webhook.json     # Pre-built Grafana dashboard
└── loadtest/k6_script.js           # k6 load test script
```
