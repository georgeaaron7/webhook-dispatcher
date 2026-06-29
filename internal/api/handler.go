package api

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/aarongeorge/webhook_dispatcher/internal/metrics"
	"github.com/aarongeorge/webhook_dispatcher/internal/model"
	"github.com/aarongeorge/webhook_dispatcher/internal/queue"
	"github.com/google/uuid"
	"github.com/go-chi/chi/v5"
)

type Handler struct {
	queue *queue.RedisQueue
}

func NewHandler(q *queue.RedisQueue) *Handler {
	return &Handler{queue: q}
}

func (h *Handler) Routes() chi.Router {
	r := chi.NewRouter()
	r.Post("/webhooks", h.IngestWebhook)
	r.Get("/dlq", h.ListDLQ)
	r.Get("/health", h.Health)
	return r
}

func (h *Handler) IngestWebhook(w http.ResponseWriter, r *http.Request) {
	var req model.IngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	if req.URL == "" {
		http.Error(w, "url is required", http.StatusBadRequest)
		return
	}

	payload, err := json.Marshal(req.Payload)
	if err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	msg := &model.WebhookMessage{
		ID:        uuid.New().String(),
		URL:       req.URL,
		Payload:   payload,
		Attempts:  0,
		CreatedAt: time.Now(),
	}

	if err := h.queue.Enqueue(r.Context(), msg); err != nil {
		log.Printf("failed to enqueue webhook %s: %v", msg.ID, err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	metrics.WebhooksReceived.Inc()
	log.Printf("webhook %s enqueued for %s", msg.ID, msg.URL)

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"id":     msg.ID,
		"status": "accepted",
	})
}

func (h *Handler) ListDLQ(w http.ResponseWriter, r *http.Request) {
	entries, err := h.queue.DLQList(r.Context(), 0, 99)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(entries)
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	if err := h.queue.Ping(r.Context()); err != nil {
		http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}
