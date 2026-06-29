package queue

import (
	"context"
	"encoding/json"
	"time"

	"github.com/aarongeorge/webhook_dispatcher/internal/model"
	"github.com/redis/go-redis/v9"
)

const (
	queueKey = "queue:webhooks"
	dlqKey   = "dlq:webhooks"
)

type RedisQueue struct {
	client *redis.Client
}

func NewRedisQueue(client *redis.Client) *RedisQueue {
	return &RedisQueue{client: client}
}

func (q *RedisQueue) Enqueue(ctx context.Context, msg *model.WebhookMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return q.client.LPush(ctx, queueKey, data).Err()
}

func (q *RedisQueue) Dequeue(ctx context.Context, timeout time.Duration) (*model.WebhookMessage, error) {
	result, err := q.client.BRPop(ctx, timeout, queueKey).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var msg model.WebhookMessage
	if err := json.Unmarshal([]byte(result[1]), &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

func (q *RedisQueue) MoveToDLQ(ctx context.Context, msg *model.WebhookMessage) error {
	entry := model.DLQEntry{
		WebhookMessage: *msg,
		MovedToDLQAt:   time.Now(),
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return q.client.LPush(ctx, dlqKey, data).Err()
}

func (q *RedisQueue) DLQList(ctx context.Context, start, stop int64) ([]model.DLQEntry, error) {
	results, err := q.client.LRange(ctx, dlqKey, start, stop).Result()
	if err != nil {
		return nil, err
	}

	entries := make([]model.DLQEntry, 0, len(results))
	for _, r := range results {
		var entry model.DLQEntry
		if err := json.Unmarshal([]byte(r), &entry); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (q *RedisQueue) QueueLen(ctx context.Context) (int64, error) {
	return q.client.LLen(ctx, queueKey).Result()
}

func (q *RedisQueue) DLQLen(ctx context.Context) (int64, error) {
	return q.client.LLen(ctx, dlqKey).Result()
}

func (q *RedisQueue) Ping(ctx context.Context) error {
	return q.client.Ping(ctx).Err()
}
