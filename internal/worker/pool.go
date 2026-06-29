package worker

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/aarongeorge/webhook_dispatcher/internal/metrics"
	"github.com/aarongeorge/webhook_dispatcher/internal/model"
	"github.com/aarongeorge/webhook_dispatcher/internal/queue"
)

const (
	maxRetries       = 5
	baseBackoff      = 2 * time.Second
	dequeueTimeout   = 5 * time.Second
)

type Pool struct {
	size       int
	queue      *queue.RedisQueue
	dispatcher *Dispatcher
}

func NewPool(size int, q *queue.RedisQueue, d *Dispatcher) *Pool {
	return &Pool{
		size:       size,
		queue:      q,
		dispatcher: d,
	}
}

func (p *Pool) Start(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < p.size; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p.worker(ctx, id)
		}(i)
	}
	wg.Wait()
}

func (p *Pool) worker(ctx context.Context, id int) {
	log.Printf("worker %d started", id)
	metrics.ActiveWorkers.Inc()
	defer metrics.ActiveWorkers.Dec()

	for {
		select {
		case <-ctx.Done():
			log.Printf("worker %d stopping", id)
			return
		default:
		}

		msg, err := p.queue.Dequeue(ctx, dequeueTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("worker %d dequeue error: %v", id, err)
			time.Sleep(time.Second)
			continue
		}
		if msg == nil {
			continue
		}

		p.processWithBackoff(ctx, id, msg)
	}
}

func (p *Pool) processWithBackoff(ctx context.Context, workerID int, msg *model.WebhookMessage) {
	for attempt := 0; attempt < maxRetries; attempt++ {
		msg.Attempts = attempt + 1

		err := p.dispatcher.Dispatch(ctx, msg)
		if err == nil {
			metrics.WebhooksDispatched.WithLabelValues("success").Inc()
			log.Printf("worker %d: webhook %s delivered (attempt %d)", workerID, msg.ID, attempt+1)
			return
		}

		msg.LastError = err.Error()
		log.Printf("worker %d: webhook %s attempt %d failed: %v", workerID, msg.ID, attempt+1, err)

		if !IsRetryable(err) {
			metrics.WebhooksDispatched.WithLabelValues("failed").Inc()
			log.Printf("worker %d: webhook %s non-retryable, dropping", workerID, msg.ID)
			return
		}

		if attempt < maxRetries-1 {
			backoff := baseBackoff * (1 << uint(attempt))
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
		}
	}

	if err := p.queue.MoveToDLQ(ctx, msg); err != nil {
		log.Printf("worker %d: failed to move webhook %s to DLQ: %v", workerID, msg.ID, err)
	}
	metrics.WebhooksDispatched.WithLabelValues("dlq").Inc()
	log.Printf("worker %d: webhook %s moved to DLQ after %d attempts", workerID, msg.ID, maxRetries)
}
