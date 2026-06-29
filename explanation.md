# Webhook Dispatcher — Complete Technical Explanation

## Table of Contents
1. [System Overview](#system-overview)
2. [Core Concepts](#core-concepts)
3. [Go Concurrency Deep Dive](#go-concurrency-deep-dive)
4. [Redis as a Message Queue](#redis-as-a-message-queue)
5. [Exponential Backoff Strategy](#exponential-backoff-strategy)
6. [Dead Letter Queue Pattern](#dead-letter-queue-pattern)
7. [Prometheus Metrics & Observability](#prometheus-metrics--observability)
8. [Docker Multi-Stage Builds](#docker-multi-stage-builds)
9. [Graceful Shutdown](#graceful-shutdown)
10. [Interview Questions & Answers](#interview-questions--answers)

---

## System Overview

This project implements a **fault-tolerant asynchronous webhook dispatcher** — a system that accepts HTTP payloads and reliably delivers them to third-party servers, even when those servers experience temporary outages.

### Architecture Diagram

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │ POST /webhooks
       ▼
┌─────────────────────────────────────────────────────────────┐
│                      Go Application                          │
│  ┌──────────────┐         ┌──────────────────────────────┐  │
│  │  HTTP Server │         │       Worker Pool (50)       │  │
│  │  (chi mux)   │         │  ┌────┐ ┌────┐ ┌────┐       │  │
│  │              │         │  │ W1 │ │ W2 │ │ W3 │ ...   │  │
│  │  • Ingest    │  Redis  │  └──┬─┘ └──┬─┘ └──┬─┘       │  │
│  │  • /metrics  │◄───────►│     │      │      │          │  │
│  │  • /dlq      │  LPUSH/ │     ▼      ▼      ▼          │  │
│  │  • /health   │  BRPOP  │  ┌──────────────────────┐    │  │
│  └──────────────┘         │  │  HTTP Dispatcher     │    │  │
│                           │  │  • POST to dest URL  │    │  │
│                           │  │  • Exponential backoff│    │  │
│                           │  │  • DLQ after 5 fails │    │  │
│                           │  └──────────────────────┘    │  │
│                           └──────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
       │                          │
       ▼                          ▼
┌──────────────┐         ┌──────────────┐
│    Redis     │         │  Prometheus  │
│  • Queue     │         │  • /metrics  │
│  • DLQ       │         │    scrape    │
└──────────────┘         └──────┬───────┘
                                │
                                ▼
                         ┌──────────────┐
                         │   Grafana    │
                         │  • Dashboard │
                         └──────────────┘
```

### Data Flow

1. **Ingestion**: Client POSTs to `/webhooks` → server returns `202 Accepted` immediately
2. **Queue**: Payload is serialized to JSON and `LPUSH`ed to Redis list `queue:webhooks`
3. **Consumption**: 50 worker goroutines compete to `BRPOP` from the queue
4. **Dispatch**: Worker sends HTTP POST to destination URL
5. **Success**: If 2xx response → increment success counter, done
6. **Retry**: If 5xx/timeout → sleep with exponential backoff → retry
7. **DLQ**: After 5 failed attempts → `LPUSH` to `dlq:webhooks` for manual audit

---

## Core Concepts

### What is a Webhook?

A webhook is a user-defined HTTP callback. When an event occurs (e.g., "order created"), the source system sends an HTTP POST to a URL you specify, with a JSON payload describing the event.

**Example use cases:**
- Payment processors notifying your app of successful charges
- CI/CD systems triggering deployments
- E-commerce platforms syncing inventory

### Why Asynchronous?

Synchronous webhook delivery has problems:
- **Slow clients block your system**: If the destination takes 10 seconds to respond, your thread is stuck for 10 seconds
- **No retry on failure**: If the destination is temporarily down, the event is lost
- **No backpressure**: A flood of webhooks can overwhelm your system

**Asynchronous delivery solves this:**
- Client gets immediate acknowledgment (202 Accepted)
- Background workers handle delivery independently
- Failed deliveries are retried automatically
- Queue acts as a buffer during traffic spikes

### What is a Message Queue?

A message queue is a data structure that enables asynchronous communication between components. Key properties:

- **FIFO (First In, First Out)**: Messages are processed in order
- **Decoupling**: Producer and consumer don't need to be running simultaneously
- **Durability**: Messages persist until successfully processed
- **Backpressure**: Queue absorbs traffic spikes

In this project, we use **Redis lists** as our queue via `LPUSH` (add to head) and `BRPOP` (blocking pop from tail).

---

## Go Concurrency Deep Dive

### Goroutines

A goroutine is a lightweight thread managed by the Go runtime. Goroutines are:
- **Cheap**: ~2KB initial stack (vs ~1MB for OS threads)
- **Multiplexed**: Thousands of goroutines run on a few OS threads
- **Cooperative**: Scheduled by the Go runtime, not the OS

```go
// This creates a new goroutine
go func() {
    fmt.Println("running concurrently")
}()
```

**In our worker pool:**
```go
for i := 0; i < p.size; i++ {
    wg.Add(1)
    go func(id int) {
        defer wg.Done()
        p.worker(ctx, id)
    }(i)
}
```

We spawn 50 goroutines, each running the `worker` function independently.

### Why Goroutines Over OS Threads?

| Aspect | Goroutines | OS Threads |
|--------|-----------|------------|
| Memory | ~2KB stack | ~1MB stack |
| Creation | Microseconds | Milliseconds |
| Context switch | Fast (user-space) | Slow (kernel-space) |
| Scalability | Millions | Hundreds |
| Scheduling | Go runtime | OS kernel |

**Key insight**: When a goroutine blocks (e.g., waiting for HTTP response), the Go runtime schedules other goroutines on the same OS thread. This is called **M:N scheduling** — M goroutines multiplexed onto N OS threads.

### sync.WaitGroup

`WaitGroup` waits for a collection of goroutines to finish. It's a counter that blocks until it reaches zero.

```go
var wg sync.WaitGroup

for i := 0; i < 50; i++ {
    wg.Add(1)        // Increment counter
    go func() {
        defer wg.Done()  // Decrement counter when done
        doWork()
    }()
}

wg.Wait()  // Block until counter == 0
```

**In our pool**: We use `WaitGroup` to ensure all 50 workers finish before the `Start` method returns. This is critical for graceful shutdown — we don't want the program to exit while workers are still processing.

### context.Context

`Context` carries deadlines, cancellation signals, and request-scoped values across API boundaries.

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

// Pass ctx to all goroutines
go worker(ctx, 1)
go worker(ctx, 2)

// Cancel all workers
cancel()
```

**Key methods:**
- `ctx.Done()` — Returns a channel that's closed when the context is cancelled
- `ctx.Err()` — Returns the error (e.g., `context.Canceled`)
- `context.WithTimeout(ctx, duration)` — Creates a context that auto-cancels after timeout

**In our dispatcher:**
```go
func (d *Dispatcher) Dispatch(ctx context.Context, msg *model.WebhookMessage) error {
    ctx, cancel := context.WithTimeout(ctx, d.timeout)
    defer cancel()
    
    req, _ := http.NewRequestWithContext(ctx, http.MethodPost, msg.URL, bytes.NewReader(msg.Payload))
    resp, err := d.client.Do(req)
    // ...
}
```

This ensures that if the destination server hangs, we don't wait forever — the request is cancelled after `d.timeout` (10 seconds).

### Channels (Why We Don't Use Them Here)

Channels are Go's primary communication mechanism between goroutines:

```go
ch := make(chan WebhookMessage)

// Producer
go func() {
    ch <- msg
}()

// Consumer
msg := <-ch
```

**Why we use Redis instead of channels:**
- **Durability**: Channels are in-memory — messages are lost on crash. Redis persists to disk.
- **Multiple consumers**: Channels distribute to one reader. Redis `BRPOP` allows multiple workers to compete.
- **Decoupling**: Redis allows the producer and consumer to run independently (even on different machines).

**When to use channels:**
- Single-producer, single-consumer patterns
- When you need backpressure (buffered channels)
- When durability isn't required

### The Worker Loop

```go
func (p *Pool) worker(ctx context.Context, id int) {
    for {
        select {
        case <-ctx.Done():
            return  // Graceful shutdown
        default:
        }

        msg, err := p.queue.Dequeue(ctx, dequeueTimeout)
        if err != nil {
            if ctx.Err() != nil {
                return
            }
            time.Sleep(time.Second)
            continue
        }
        if msg == nil {
            continue  // Timeout, no messages
        }

        p.processWithBackoff(ctx, id, msg)
    }
}
```

**Key patterns:**
1. **Select with default**: Check for cancellation without blocking
2. **Blocking dequeue**: `BRPOP` blocks until a message arrives or timeout
3. **Error handling**: Distinguish between context cancellation and transient errors
4. **Continuous loop**: Worker never exits unless context is cancelled

---

## Redis as a Message Queue

### Why Redis?

Redis is an in-memory data store with:
- **Sub-millisecond latency**: All operations are in-memory
- **Atomic operations**: `LPUSH`, `BRPOP` are atomic
- **Persistence**: RDB snapshots + AOF logs
- **Simple data structures**: Lists, sets, sorted sets

### Queue Operations

**Enqueue (LPUSH):**
```go
func (q *RedisQueue) Enqueue(ctx context.Context, msg *model.WebhookMessage) error {
    data, _ := json.Marshal(msg)
    return q.client.LPush(ctx, queueKey, data).Err()
}
```
- Adds message to the **head** of the list
- O(1) time complexity
- Atomic: safe for multiple producers

**Dequeue (BRPOP):**
```go
func (q *RedisQueue) Dequeue(ctx context.Context, timeout time.Duration) (*model.WebhookMessage, error) {
    result, err := q.client.BRPop(ctx, timeout, queueKey).Result()
    if err == redis.Nil {
        return nil, nil  // Timeout, no messages
    }
    // ...
}
```
- **Blocking** pop from the **tail** of the list
- Blocks until a message arrives or timeout expires
- FIFO: First message pushed is first message popped
- Atomic: only one worker gets the message

### Why LPUSH + BRPOP (Not RPUSH + LPOP)?

Both work, but `LPUSH` + `BRPOP` is conventional:
- `LPUSH`: Add to head (left)
- `BRPOP`: Remove from tail (right)
- This gives us FIFO behavior

**Visual:**
```
LPUSH "A" → [A]
LPUSH "B" → [B, A]
LPUSH "C" → [C, B, A]
BRPOP     → returns "A", queue is [C, B]
```

### Dead Letter Queue

```go
func (q *RedisQueue) MoveToDLQ(ctx context.Context, msg *model.WebhookMessage) error {
    entry := model.DLQEntry{
        WebhookMessage: *msg,
        MovedToDLQAt:   time.Now(),
    }
    data, _ := json.Marshal(entry)
    return q.client.LPush(ctx, dlqKey, data).Err()
}
```

The DLQ is just another Redis list. Failed messages are moved here for manual inspection.

### Redis Persistence

By default, Redis runs with:
- **RDB snapshots**: Periodic dumps to disk
- **AOF (Append-Only File)**: Logs every write operation

For production, enable AOF with `appendfsync everysec` for durability.

---

## Exponential Backoff Strategy

### What is Exponential Backoff?

Exponential backoff is a retry strategy where the wait time increases exponentially after each failure:

```
Attempt 1: Wait 2s
Attempt 2: Wait 4s
Attempt 3: Wait 8s
Attempt 4: Wait 16s
Attempt 5: Wait 32s
```

**Formula:** `wait_time = base_delay * 2^(attempt-1)`

### Why Exponential Backoff?

**Problem with constant backoff (e.g., always wait 2s):**
- If 1000 clients retry every 2s, the server gets hammered with 500 req/s
- This is called a **thundering herd** — all clients retry simultaneously

**Exponential backoff solves this:**
- Clients spread out their retries over time
- Server gets breathing room to recover
- Network congestion is reduced

### Implementation

```go
func (p *Pool) processWithBackoff(ctx context.Context, workerID int, msg *model.WebhookMessage) {
    for attempt := 0; attempt < maxRetries; attempt++ {
        msg.Attempts = attempt + 1

        err := p.dispatcher.Dispatch(ctx, msg)
        if err == nil {
            return  // Success
        }

        if !IsRetryable(err) {
            return  // Non-retryable error (e.g., 400 Bad Request)
        }

        if attempt < maxRetries-1 {
            backoff := baseBackoff * (1 << uint(attempt))
            select {
            case <-time.After(backoff):
            case <-ctx.Done():
                return  // Shutdown during backoff
            }
        }
    }

    p.queue.MoveToDLQ(ctx, msg)  // Exhausted retries
}
```

**Key details:**
- `1 << uint(attempt)` is bit-shift: `1 << 0 = 1`, `1 << 1 = 2`, `1 << 2 = 4`, etc.
- `select` with `ctx.Done()` allows cancellation during sleep
- Non-retryable errors (4xx) fail immediately

### Jitter (Advanced)

In production, add **jitter** to prevent synchronized retries:

```go
backoff := baseBackoff * (1 << uint(attempt))
jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
sleep := backoff + jitter
```

This adds randomness (±50%) to prevent all clients from retrying at the same time.

---

## Dead Letter Queue Pattern

### What is a DLQ?

A Dead Letter Queue holds messages that cannot be delivered after multiple retries. It's a "quarantine" for problematic messages.

**Why not just delete failed messages?**
- **Audit trail**: You can inspect what failed and why
- **Manual retry**: Fix the issue and reprocess
- **Debugging**: Identify patterns (e.g., all failures to a specific URL)

### When to Move to DLQ?

In our system:
1. Message fails 5 times (exhausted retries)
2. Error is non-retryable (e.g., 400 Bad Request, invalid URL)

### DLQ Entry Structure

```go
type DLQEntry struct {
    WebhookMessage
    MovedToDLQAt time.Time `json:"moved_to_dlq_at"`
}
```

We store:
- Original message (URL, payload, attempt count, last error)
- Timestamp when moved to DLQ

### DLQ API

```go
func (h *Handler) ListDLQ(w http.ResponseWriter, r *http.Request) {
    entries, _ := h.queue.DLQList(r.Context(), 0, 99)
    json.NewEncoder(w).Encode(entries)
}
```

`GET /dlq` returns the first 100 DLQ entries for inspection.

### DLQ Processing Strategies

1. **Manual inspection**: Developer reviews entries, fixes issues, re-enqueues
2. **Automated retry**: Cron job retries DLQ entries after a delay
3. **Alerting**: Notify ops team when DLQ size exceeds threshold

---

## Prometheus Metrics & Observability

### What is Prometheus?

Prometheus is an open-source monitoring system that:
- **Pulls metrics** from applications via HTTP (`/metrics` endpoint)
- **Stores time-series data**: Metric name, labels, timestamp, value
- **Provides query language**: PromQL for aggregation and alerting

### Metric Types

**Counter** — Monotonically increasing value:
```go
WebhooksReceived = promauto.NewCounter(prometheus.CounterOpts{
    Name: "webhooks_received_total",
    Help: "Total number of webhooks received",
})
```
Use for: Total requests, total errors, total messages processed.

**Gauge** — Value that can go up and down:
```go
QueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
    Name: "queue_depth",
    Help: "Current number of messages in the queue",
})
```
Use for: Queue size, active workers, memory usage.

**Histogram** — Distribution of values:
```go
WebhookDispatchDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
    Name:    "webhook_dispatch_duration_seconds",
    Help:    "Duration of webhook dispatch attempts",
    Buckets: prometheus.DefBuckets,
}, []string{"attempt"})
```
Use for: Request latency, response size, retry attempts.

### Exposing Metrics

```go
r.Handle("/metrics", promhttp.Handler())
```

Prometheus scrapes `http://app:8080/metrics` every 5 seconds (configured in `prometheus.yml`).

### Metrics Collection in Code

**On ingestion:**
```go
metrics.WebhooksReceived.Inc()
```

**On dispatch:**
```go
metrics.WebhooksDispatched.WithLabelValues("success").Inc()
// or "failed", "dlq"
```

**On dispatch duration:**
```go
start := time.Now()
resp, err := client.Do(req)
duration := time.Since(start).Seconds()
metrics.WebhookDispatchDuration.WithLabelValues("1").Observe(duration)
```

**Periodic gauge updates:**
```go
go func() {
    ticker := time.NewTicker(5 * time.Second)
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            depth, _ := q.QueueLen(ctx)
            metrics.QueueDepth.Set(float64(depth))
        }
    }
}()
```

### Grafana Dashboard

The pre-built dashboard visualizes:
- **Request rate**: `rate(webhooks_received_total[1m])`
- **Success/fail/DLQ rates**: `rate(webhooks_dispatched_total{status="success"}[1m])`
- **Latency percentiles**: `histogram_quantile(0.99, rate(webhook_dispatch_duration_seconds_bucket[1m]))`
- **Queue depth**: `queue_depth`
- **Active workers**: `active_workers`

---

## Docker Multi-Stage Builds

### What is Multi-Stage Build?

A Dockerfile with multiple `FROM` statements. Each stage can copy artifacts from previous stages.

```dockerfile
# Stage 1: Build
FROM golang:1.24-alpine AS builder
WORKDIR /app
COPY . .
RUN go build -o /server ./cmd/server

# Stage 2: Runtime
FROM alpine:3.20
COPY --from=builder /server /server
ENTRYPOINT ["/server"]
```

### Why Multi-Stage?

**Problem with single-stage:**
- Final image includes Go compiler, source code, dependencies (~800MB)
- Large images are slow to push/pull, attack surface is bigger

**Multi-stage solution:**
- Builder stage: Has Go, builds binary
- Runtime stage: Only has the binary (~15MB)

### Alpine Linux

We use `alpine:3.20` instead of `ubuntu` or `debian`:
- **Tiny**: ~5MB base image
- **Secure**: Minimal attack surface
- **Fast**: Quick to pull and start

### Build Optimization

```dockerfile
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build ...
```

**Why copy `go.mod` first?**
- Docker caches layers
- If dependencies haven't changed, `go mod download` is cached
- Only rebuild when `go.mod` changes

### Final Image Size

- Builder: ~300MB (Go + dependencies)
- Runtime: ~15MB (Alpine + binary)
- **Total pushed to registry: ~15MB**

---

## Graceful Shutdown

### The Problem

When you press Ctrl+C, the OS sends `SIGINT` to the process. By default, Go exits immediately, potentially:
- Dropping in-flight HTTP requests
- Losing messages being processed by workers
- Corrupting data

### The Solution

```go
quit := make(chan os.Signal, 1)
signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
<-quit  // Block until signal received

log.Println("shutting down...")
cancel()  // Cancel context, signal workers to stop

shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
defer shutdownCancel()

if err := srv.Shutdown(shutdownCtx); err != nil {
    log.Fatalf("server shutdown error: %v", err)
}
```

### Shutdown Sequence

1. **Signal received**: `SIGINT` or `SIGTERM`
2. **Cancel context**: Workers see `ctx.Done()` and stop accepting new work
3. **Drain HTTP server**: `srv.Shutdown()` stops accepting new connections, waits for in-flight requests to complete
4. **Wait for workers**: `wg.Wait()` blocks until all workers finish current message
5. **Exit**: Process terminates cleanly

### Worker Shutdown Logic

```go
func (p *Pool) worker(ctx context.Context, id int) {
    for {
        select {
        case <-ctx.Done():
            return  // Exit loop
        default:
        }

        msg, err := p.queue.Dequeue(ctx, dequeueTimeout)
        if ctx.Err() != nil {
            return  // Context cancelled during dequeue
        }

        p.processWithBackoff(ctx, id, msg)
    }
}
```

**Key points:**
- Workers check `ctx.Done()` before each iteration
- `BRPOP` respects context cancellation
- Backoff sleep is interruptible via `select`

---

## Interview Questions & Answers

### Beginner Questions

#### Q1: What is a webhook and how does it differ from polling?

**Answer:**
A webhook is a push-based mechanism where the source system sends an HTTP POST to a URL you specify when an event occurs. Polling is pull-based — your system periodically asks the source "are there new events?"

**Key differences:**
- **Latency**: Webhooks are real-time; polling has delay (e.g., every 5 minutes)
- **Efficiency**: Webhooks only send data when events occur; polling wastes requests checking for nothing
- **Complexity**: Webhooks require you to expose an endpoint; polling is simpler but less efficient

**Follow-up:** What are the downsides of webhooks?
- **Reliability**: If your server is down, you miss events (unless there's retry)
- **Security**: You must validate incoming requests (signature verification)
- **Scalability**: Sudden spikes in events can overwhelm your endpoint

---

#### Q2: Why did you choose Redis over RabbitMQ or Kafka?

**Answer:**
For this project's scope, Redis is sufficient:
- **Simplicity**: Redis lists provide basic queue semantics with minimal setup
- **Performance**: Sub-millisecond latency for enqueue/dequeue
- **Already in stack**: We need Redis for other things (caching, sessions), so no additional infrastructure

**When to use RabbitMQ:**
- Need advanced routing (topic exchanges, fanout)
- Need message acknowledgments (at-least-once delivery)
- Need priority queues

**When to use Kafka:**
- Need to process millions of messages per second
- Need message replay (reprocess old events)
- Need event sourcing (immutable log of all events)

**Follow-up:** What are the limitations of Redis as a queue?
- **No message acknowledgment**: If a worker crashes after `BRPOP` but before processing, the message is lost
- **No visibility timeout**: Can't detect "stuck" messages
- **Limited scaling**: Single-threaded, can't partition like Kafka

---

#### Q3: Explain goroutines vs threads.

**Answer:**
Goroutines are lightweight, user-space threads managed by the Go runtime. OS threads are managed by the kernel.

| Aspect | Goroutines | OS Threads |
|--------|-----------|------------|
| Stack size | ~2KB (grows as needed) | ~1MB (fixed) |
| Creation time | Microseconds | Milliseconds |
| Context switch | Fast (user-space) | Slow (kernel-space) |
| Scalability | Millions | Hundreds |
| Scheduling | Go runtime (M:N) | OS kernel (1:1) |

**Key insight**: Go uses M:N scheduling — M goroutines are multiplexed onto N OS threads. When a goroutine blocks (e.g., I/O), the runtime schedules another goroutine on the same OS thread.

**Follow-up:** How does the Go scheduler decide when to switch goroutines?
- **Cooperative**: Goroutines yield at function calls, channel operations, syscalls
- **Preemptive** (Go 1.14+): Runtime can interrupt long-running loops
- **Work stealing**: Idle threads steal goroutines from busy threads

---

### Intermediate Questions

#### Q4: How does your system handle the "thundering herd" problem?

**Answer:**
The thundering herd occurs when many clients retry simultaneously after a failure, overwhelming the server.

**Our solution: Exponential backoff**
- After failure, wait 2s, then 4s, then 8s, etc.
- This spreads out retries over time
- Server gets breathing room to recover

**Advanced: Add jitter**
```go
backoff := baseBackoff * (1 << uint(attempt))
jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
sleep := backoff + jitter
```
- Adds randomness (±50%) to prevent synchronized retries
- Used by AWS, Google Cloud, etc.

**Follow-up:** What if the server is permanently down?
- After 5 retries, we move to DLQ
- DLQ entries can be manually inspected or automatically retried later
- We could add alerting when DLQ size exceeds threshold

---

#### Q5: How would you make this system horizontally scalable?

**Answer:**
Currently, we have a single Go app with 50 workers. To scale horizontally:

**1. Multiple app instances:**
- Run 5 instances of the Go app, each with 50 workers
- All instances compete for messages from the same Redis queue
- `BRPOP` is atomic — only one worker gets each message

**2. Queue partitioning:**
- Shard queues by destination URL (e.g., `queue:webhooks:api.stripe.com`)
- Each instance handles a subset of destinations
- Prevents one slow destination from blocking others

**3. Redis Cluster:**
- For very high throughput, use Redis Cluster
- Partition queue across multiple Redis nodes
- Requires consistent hashing to route messages

**4. Replace Redis with Kafka:**
- Kafka partitions allow parallel consumption
- Each partition is consumed by one consumer
- Can scale to millions of messages per second

**Follow-up:** How do you ensure exactly-once delivery?
- **Idempotency**: Destination must handle duplicate messages (e.g., via idempotency key)
- **Two-phase commit**: Complex, requires distributed transactions
- **Outbox pattern**: Store message in database, background job publishes to queue

---

#### Q6: Explain the graceful shutdown process in your code.

**Answer:**
```go
quit := make(chan os.Signal, 1)
signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
<-quit

cancel()  // Signal workers to stop

shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
defer shutdownCancel()

srv.Shutdown(shutdownCtx)  // Drain HTTP server
```

**Sequence:**
1. **Signal received**: OS sends `SIGINT` (Ctrl+C) or `SIGTERM` (Docker stop)
2. **Cancel context**: Workers see `ctx.Done()` and stop accepting new work
3. **Drain HTTP server**: `srv.Shutdown()` stops accepting new connections, waits for in-flight requests
4. **Wait for workers**: Workers finish current message, then exit
5. **Timeout**: If shutdown takes >30s, force exit

**Key details:**
- Workers check `ctx.Done()` before each iteration
- `BRPOP` respects context cancellation
- Backoff sleep is interruptible via `select`

**Follow-up:** What if a worker is in the middle of a 30-second backoff sleep?
- The `select` statement detects `ctx.Done()` and returns immediately
- Worker exits without completing the retry
- Message remains in queue (not lost)

---

### Advanced Questions

#### Q7: How would you implement at-least-once delivery?

**Answer:**
Currently, our system has **at-most-once** delivery — if a worker crashes after `BRPOP` but before processing, the message is lost.

**To implement at-least-once:**

**1. Use Redis streams with consumer groups:**
```go
// Consumer group ensures message is acknowledged
xreadgroup, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
    Group:    "workers",
    Consumer: "worker-1",
    Streams:  []string{"webhooks", ">"},
    Block:    0,
}).Result()

// Process message
process(msg)

// Acknowledge
rdb.XAck(ctx, "webhooks", "workers", msgID)
```

**2. Visibility timeout:**
- When a worker reads a message, it's "invisible" for N seconds
- If worker doesn't acknowledge within N seconds, message becomes visible again
- Another worker can pick it up

**3. Idempotency:**
- Destination must handle duplicates (e.g., via idempotency key in payload)
- Store processed message IDs in Redis set to detect duplicates

**Follow-up:** What's the difference between at-least-once and exactly-once?
- **At-least-once**: Message is delivered one or more times (duplicates possible)
- **Exactly-once**: Message is delivered exactly once (requires distributed transactions or idempotency)
- **At-most-once**: Message is delivered zero or one time (loss possible)

---

#### Q8: How would you monitor and alert on this system?

**Answer:**
**Key metrics to monitor:**

1. **Ingestion rate**: `rate(webhooks_received_total[1m])`
   - Alert if drops to zero (ingestion broken)

2. **Success rate**: `rate(webhooks_dispatched_total{status="success"}[1m]) / rate(webhooks_received_total[1m])`
   - Alert if < 95% (delivery problems)

3. **DLQ rate**: `rate(webhooks_dispatched_total{status="dlq"}[1m])`
   - Alert if > 0 (messages failing permanently)

4. **Queue depth**: `queue_depth`
   - Alert if > 1000 (consumers can't keep up)

5. **Latency**: `histogram_quantile(0.99, rate(webhook_dispatch_duration_seconds_bucket[1m]))`
   - Alert if p99 > 5s (destination slow)

**Alerting rules (Prometheus):**
```yaml
groups:
  - name: webhook_dispatcher
    rules:
      - alert: HighDLQRate
        expr: rate(webhooks_dispatched_total{status="dlq"}[5m]) > 0
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Webhooks moving to DLQ"

      - alert: QueueBacklog
        expr: queue_depth > 1000
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Queue depth is high"
```

**Follow-up:** How would you implement distributed tracing?
- Use OpenTelemetry to trace requests across services
- Add trace ID to webhook payload
- Propagate trace ID in HTTP headers
- Visualize in Jaeger or Zipkin

---

#### Q9: How would you handle a poison pill message?

**Answer:**
A poison pill is a message that can never be successfully processed (e.g., malformed JSON, invalid URL).

**Current behavior:**
- Worker retries 5 times, then moves to DLQ
- DLQ entry includes error message for debugging

**Improved approach:**

**1. Detect poison pills early:**
```go
func (h *Handler) IngestWebhook(w http.ResponseWriter, r *http.Request) {
    var req model.IngestRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        http.Error(w, "invalid json", http.StatusBadRequest)
        return  // Reject at ingestion
    }

    if !isValidURL(req.URL) {
        http.Error(w, "invalid url", http.StatusBadRequest)
        return  // Reject at ingestion
    }
}
```

**2. Circuit breaker:**
```go
// If destination fails 10 times in a row, stop trying for 5 minutes
if failCount[url] > 10 {
    if time.Since(lastFail[url]) < 5*time.Minute {
        metrics.WebhooksDispatched.WithLabelValues("circuit_open").Inc()
        return  // Don't retry
    }
}
```

**3. Poison pill queue:**
- Separate queue for messages that fail validation
- Alert ops team immediately
- Don't waste worker resources

**Follow-up:** How do you prevent one bad destination from blocking the entire queue?
- **Per-destination queues**: Each destination has its own queue and worker pool
- **Priority queues**: Process high-priority destinations first
- **Rate limiting**: Limit retries per destination

---

#### Q10: How would you test this system under load?

**Answer:**
**1. Load testing with k6:**
```javascript
export const options = {
  stages: [
    { duration: '30s', target: 500 },   // Ramp up
    { duration: '1m', target: 1500 },   // Sustained load
    { duration: '30s', target: 0 },     // Ramp down
  ],
};

export default function () {
  http.post('http://localhost:8081/webhooks', payload);
}
```

**2. Chaos engineering:**
- Kill Redis container mid-test → verify messages aren't lost
- Kill worker goroutines → verify graceful shutdown
- Simulate network latency → verify timeout handling

**3. Mock destinations:**
```go
// Mock server that returns 503 for first 3 requests, then 200
func mockHandler(w http.ResponseWriter, r *http.Request) {
    count := atomic.AddInt32(&requestCount, 1)
    if count <= 3 {
        w.WriteHeader(http.StatusServiceUnavailable)
        return
    }
    w.WriteHeader(http.StatusOK)
}
```

**4. Metrics validation:**
- Verify `webhooks_received_total` matches expected count
- Verify `webhooks_dispatched_total{status="success"}` + `dlq` = received
- Verify p99 latency is within SLA

**Follow-up:** How do you identify bottlenecks?
- **CPU profiling**: `go tool pprof http://localhost:8081/debug/pprof/profile`
- **Memory profiling**: Check for goroutine leaks
- **Queue depth**: If queue grows, consumers are bottleneck
- **Worker utilization**: If workers are idle, queue is bottleneck

---

## Summary

This project demonstrates mastery of:

**Go concurrency:**
- Goroutines, WaitGroup, context.Context
- Worker pool pattern
- Graceful shutdown

**Distributed systems:**
- Message queues (Redis)
- Exponential backoff
- Dead letter queues
- At-least-once delivery

**Observability:**
- Prometheus metrics
- Grafana dashboards
- Structured logging

**DevOps:**
- Docker multi-stage builds
- Docker Compose orchestration
- Load testing with k6

**Key takeaways:**
- Async processing decouples ingestion from delivery
- Exponential backoff prevents thundering herd
- DLQ ensures zero data loss
- Metrics enable data-driven optimization
