package main

import (
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
)

// server hosts the HTTP endpoints and holds shared runtime dependencies.
type server struct {
	producer *producer
	ready    *atomic.Bool
}

func newServer(p *producer, ready *atomic.Bool) *server {
	return &server{producer: p, ready: ready}
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("POST /orders", s.handleOrders)
	return mux
}

// handleHealth returns 200 only once every dependency (Kafka, all databases,
// all consumers) is ready; otherwise 503.
func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	if s.ready.Load() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}
	http.Error(w, `{"status":"not ready"}`, http.StatusServiceUnavailable)
}

// handleOrders validates the request, publishes the exact raw body to the topic
// selected by fulfillmentType, waits for the Kafka ack, then returns 202.
func (s *server) handleOrders(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "could not read request body")
		return
	}

	ev, err := parseAndValidate(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	rt, ok := routeByFulfillmentType(ev.FulfillmentType)
	if !ok {
		// Unreachable: parseAndValidate already checked the route exists.
		writeError(w, http.StatusBadRequest, "unknown fulfillmentType")
		return
	}

	// Publish the exact raw body, keyed by eventId, and wait for the broker ack.
	if err := s.producer.publish(r.Context(), rt.topic, ev.EventID, body); err != nil {
		writeError(w, http.StatusServiceUnavailable, "could not publish to Kafka")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":  "accepted",
		"eventId": ev.EventID,
	})
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
