package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aarongeorge/webhook_dispatcher/internal/api"
	"github.com/aarongeorge/webhook_dispatcher/internal/metrics"
	"github.com/aarongeorge/webhook_dispatcher/internal/queue"
	"github.com/aarongeorge/webhook_dispatcher/internal/worker"
	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func main() {
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	workerCount := 50
	dispatchTimeout := 10 * time.Second
	serverPort := getEnv("PORT", "8080")

	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("failed to connect to redis: %v", err)
	}
	log.Println("connected to redis")

	q := queue.NewRedisQueue(rdb)
	dispatcher := worker.NewDispatcher(dispatchTimeout)
	pool := worker.NewPool(workerCount, q, dispatcher)

	go pool.Start(ctx)

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if depth, err := q.QueueLen(ctx); err == nil {
					metrics.QueueDepth.Set(float64(depth))
				}
				if size, err := q.DLQLen(ctx); err == nil {
					metrics.DLQSize.Set(float64(size))
				}
			}
		}
	}()

	handler := api.NewHandler(q)

	r := chi.NewRouter()
	r.Use(chiMiddleware.Logger)
	r.Use(chiMiddleware.Recoverer)
	r.Mount("/", handler.Routes())
	r.Handle("/metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:    ":" + serverPort,
		Handler: r,
	}

	go func() {
		log.Printf("server listening on :%s", serverPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("shutting down...")

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("server shutdown error: %v", err)
	}
	log.Println("server stopped")
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
