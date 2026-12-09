package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
	"github.com/zvillon/pulse-ingest/internal/ingest"
	"github.com/zvillon/pulse-ingest/internal/ratelimit"
	"github.com/zvillon/pulse-ingest/internal/storage"
)

func main() {
	// Init env variable
	err := godotenv.Load(".env")

	if err != nil {
		log.Println("no .env file, using environment variables")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Init redis
	redisPort, serverDomain := os.Getenv("REDIS_PORT"), os.Getenv("SERVER_DOMAIN")
	rdb := redis.NewClient(&redis.Options{
		Addr: serverDomain + ":" + redisPort,
	})
	defer rdb.Close()

	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := ratelimit.Ping(pingCtx, rdb); err != nil {
		log.Fatalf("Connection to Redis failed : %v", err)
	}
	log.Printf("Connection to Redis successful")

	// Init database
	dbURL := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(os.Getenv("POSTGRES_USER"), os.Getenv("POSTGRES_PASSWORD")),
		Host:     net.JoinHostPort(serverDomain, os.Getenv("POSTGRES_PORT")),
		Path:     os.Getenv("POSTGRES_DB"),
		RawQuery: "sslmode=disable",
	}

	store, err := storage.NewPostgresStore(ctx, &dbURL)
	if err != nil {
		log.Fatalf("Connection to Postgres failed: %v", err)
	}
	defer store.Close()
	log.Printf("Connection to Postgres successful")

	pipeline := ingest.NewPipeline(store, 10000, 10, 2*time.Second)

	workerDone := make(chan struct{})
	go func() {
		pipeline.StartWorker(ctx)
		close(workerDone)
	}()

	limiter := ratelimit.NewLimiter(rdb, 50, 1*time.Minute)

	// Init mux, go's native http package
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	// ingestHandler := http.HandlerFunc(handleIngestEvent)
	mux.Handle("POST /v1/events", limiter.Middleware(handleIngestEvent(pipeline)))

	serverPort := os.Getenv("SERVER_PORT")

	server := &http.Server{
		Addr:    ":" + serverPort,
		Handler: mux,
	}

	go func() {
		log.Printf("Server is running on %s:%s", serverDomain, serverPort)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Internal server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Signal received, stopping the server..")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	server.Shutdown(shutdownCtx)

	<-workerDone
	log.Println("Server stopped without any leaks.")
}

func handleIngestEvent(pipeline *ingest.Pipeline) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var event ingest.Event

		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			http.Error(w, `{"error":"Invalid JSON"}`, http.StatusBadRequest)
			return
		}

		if event.Source == "" || event.Type == "" {
			http.Error(w, `{"error":"Fields: 'source' and 'type' are required"}`, http.StatusBadRequest)
			return
		}

		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now().UTC()
		}

		if err := pipeline.Enqueue(event); err != nil {
			if errors.Is(err, ingest.ErrQueueFull) {
				http.Error(w, `{"error":"Server overloaded, try again later"}`, http.StatusServiceUnavailable)
				return
			}
			http.Error(w, `{"error":"Internal error"}`, http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"status":"accepted"}`))
	}
}
