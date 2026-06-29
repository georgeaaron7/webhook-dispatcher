package model

import (
	"time"
)

type WebhookMessage struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Payload   []byte    `json:"payload"`
	Attempts  int       `json:"attempts"`
	LastError string    `json:"last_error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type IngestRequest struct {
	URL     string `json:"url"`
	Payload any    `json:"payload"`
}

type DLQEntry struct {
	WebhookMessage
	MovedToDLQAt time.Time `json:"moved_to_dlq_at"`
}
