package main

import (
	"encoding/json"
	"log"
	"net/http"
	"time"
)

type Event struct {
	Source    string         `json:"source"`
	Type      string         `json:"type"`
	Payload   map[string]any `json:"payload"`
	Timestamp time.Time      `json:"time"`
}

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("Get /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	mux.HandleFunc("POST /v1/events", handleIngestEvent)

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
