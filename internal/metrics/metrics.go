package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	WebhooksReceived = promauto.NewCounter(prometheus.CounterOpts{
		Name: "webhooks_received_total",
		Help: "Total number of webhooks received",
	})

	WebhooksDispatched = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "webhooks_dispatched_total",
		Help: "Total number of webhooks dispatched by outcome",
	}, []string{"status"})

	WebhookDispatchDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "webhook_dispatch_duration_seconds",
		Help:    "Duration of webhook dispatch attempts",
		Buckets: prometheus.DefBuckets,
	}, []string{"attempt"})

	QueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "queue_depth",
		Help: "Current number of messages in the queue",
	})

	DLQSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dlq_size",
		Help: "Current number of messages in the dead letter queue",
	})

	ActiveWorkers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "active_workers",
		Help: "Number of currently active worker goroutines",
	})
)
