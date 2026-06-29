# Webhook Dispatcher

Send a destination URL and a JSON payload to `POST /webhooks`. The API puts the job in Redis and returns `202 Accepted` once it's queued. A worker sends the payload in the background.

Workers try up to five times for network errors and HTTP 5xx responses, waiting 2, 4, 8, then 16 seconds between attempts. Jobs that exhaust their retries go to the dead letter queue. Other non-2xx responses are dropped. Workers remove jobs from Redis when they pick them up, so a process crash can lose work that's already in progress.

## Try it with Docker Compose

```sh
docker compose up --build -d
curl http://localhost:8081/health
curl -X POST http://localhost:8081/webhooks \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/post","payload":{"event":"order.created"}}'
```

Use `GET /dlq` to inspect failed deliveries and `GET /metrics` for Prometheus metrics. The Compose stack exposes Prometheus on port 9090 and Grafana on port 3000. The local Grafana login is `admin` / `admin`.

To run the dispatcher outside Docker, start Redis on port 6379 and use Go 1.24 or newer:

```sh
go run ./cmd/server
```

It listens on port 8080 by default. Override `PORT` or `REDIS_ADDR` to change those settings.

## Load test

Before running the k6 script, replace the destination URL in [the script](loadtest/k6_script.js) with a receiver you control. `TARGET_URL` points k6 at the dispatcher itself.

```sh
TARGET_URL=http://localhost:8081 k6 run loadtest/k6_script.js
```

The script ramps to 1,500 virtual users and checks whether 95% of ingestion requests finish in under 500 ms.
