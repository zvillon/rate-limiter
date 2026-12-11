package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/zvillon/pulse-ingest/internal/ingest"
)

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, `{"status":"ok"}`)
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

		writeJSON(w, http.StatusAccepted, `{"status":"accepted"}`)
	}
}

func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write([]byte(body))
}
