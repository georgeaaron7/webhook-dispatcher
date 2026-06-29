package worker

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/aarongeorge/webhook_dispatcher/internal/metrics"
	"github.com/aarongeorge/webhook_dispatcher/internal/model"
)

type Dispatcher struct {
	client  *http.Client
	timeout time.Duration
}

func NewDispatcher(timeout time.Duration) *Dispatcher {
	return &Dispatcher{
		client: &http.Client{
			Timeout: timeout,
		},
		timeout: timeout,
	}
}

func (d *Dispatcher) Dispatch(ctx context.Context, msg *model.WebhookMessage) error {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, msg.URL, bytes.NewReader(msg.Payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := d.client.Do(req)
	duration := time.Since(start).Seconds()
	metrics.WebhookDispatchDuration.WithLabelValues(fmt.Sprintf("%d", msg.Attempts)).Observe(duration)

	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	if resp.StatusCode >= 500 {
		return fmt.Errorf("server error: %d %s", resp.StatusCode, resp.Status)
	}

	return fmt.Errorf("non-retryable error: %d %s", resp.StatusCode, resp.Status)
}

func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	errStr := err.Error()
	return contains(errStr, "server error") || contains(errStr, "timeout") || contains(errStr, "EOF") || contains(errStr, "connection")
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchSubstring(s, substr)
}

func searchSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
