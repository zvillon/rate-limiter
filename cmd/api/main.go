package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zvillon/pulse-ingest/internal/config"
	"github.com/zvillon/pulse-ingest/internal/ingest"
	"github.com/zvillon/pulse-ingest/internal/ratelimit"
	"github.com/zvillon/pulse-ingest/internal/storage"
)

const (
	startupTimeout  = 5 * time.Second
	shutdownTimeout = 5 * time.Second

	queueSize     = 50000
	batchSize     = 250
	flushInterval = 500 * time.Millisecond

	rateLimit       = 2000
	rateLimitWindow = time.Minute
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run returns errors instead of exiting, so that deferred cleanups are executed.
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rdb.Close()

	if err := ratelimit.Ping(startupCtx, rdb); err != nil {
		return fmt.Errorf("Connection to Redis failed: %w", err)
	}
	log.Println("Connection to Redis successful")

	store, err := storage.NewPostgresStore(startupCtx, cfg.PostgresURL)
	if err != nil {
		return fmt.Errorf("Connection to Postgres failed: %w", err)
	}
	defer store.Close()
	log.Println("Connection to Postgres successful")

	pipeline := ingest.NewPipeline(store, queueSize, batchSize, flushInterval)

	workerCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		pipeline.StartWorker(workerCtx)
	}()
	defer func() {
		stopWorker()
		<-workerDone
	}()

	limiter := ratelimit.NewLimiter(rdb, rateLimit, rateLimitWindow)

	return serve(ctx, newServer(cfg.ServerAddr, limiter, pipeline))
}

func newServer(addr string, limiter *ratelimit.Limiter, pipeline *ingest.Pipeline) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.Handle("POST /v1/events", limiter.Middleware(handleIngestEvent(pipeline)))

	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func serve(ctx context.Context, server *http.Server) error {
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Server is listening on %s", server.Addr)
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		return fmt.Errorf("HTTP server: %w", err)
	case <-ctx.Done():
		log.Println("Signal received, stopping the server..")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("server shutdown: %w", err)
	}
	return nil
}
