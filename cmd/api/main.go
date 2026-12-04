package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
	"github.com/zvillon/pulse-ingest/internal/ratelimit"
)

type Event struct {
	Source    string         `json:"source"`
	Type      string         `json:"type"`
	Payload   map[string]any `json:"payload"`
	Timestamp time.Time      `json:"time"`
}

func main() {
	// Init env variable
	err := godotenv.Load(".env")

	if err != nil {
		log.Println("no .env file, using environment variables")
	}

	// Init redis
	redisPort, serverDomain := os.Getenv("REDIS_PORT"), os.Getenv("SERVER_DOMAIN")
	rdb := redis.NewClient(&redis.Options{
		Addr: serverDomain + ":" + redisPort,
	})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := ratelimit.Ping(ctx, rdb); err != nil {
		log.Fatalf("Connection to Redis failed : %v", err)
	}
	log.Printf("Connection to Redis successful")

	limiter := ratelimit.NewLimiter(rdb, 5, 1*time.Minute)

	// Init mux, go's native http package
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	ingestHandler := http.HandlerFunc(handleIngestEvent)
	mux.Handle("POST /v1/events", limiter.Middleware(ingestHandler))

	addr := ":8080"

	log.Printf("Server started on port %s", addr)

	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("Internal server error : %v", err)
	}
}

func handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	var event Event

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

	log.Printf("Received Event -> From: %s | Type: %s | Time: %s", event.Source, event.Type, event.Timestamp.Format(time.RFC3339))

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte(`{"status":"accepted"}`))
}
