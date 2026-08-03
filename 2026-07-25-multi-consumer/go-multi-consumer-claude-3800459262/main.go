package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

type app struct {
	writer *kafka.Writer
	ready  atomic.Bool
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a := &app{}

	// Start the HTTP server up front so /health is reachable and reports "not
	// ready" (503) until every dependency has been wired up.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", a.handleHealth)
	mux.HandleFunc("/orders", a.handleOrders)
	srv := &http.Server{Addr: httpAddr, Handler: mux}

	serveErr := make(chan error, 1)
	go func() {
		log.Printf("http listening on %s", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	// Wire up dependencies. Fatal if we cannot reach the benchmark infra.
	transport := newTransport()
	if err := checkKafka(ctx, transport); err != nil {
		log.Fatalf("kafka not reachable: %v", err)
	}
	a.writer = newWriter(transport)

	var consumers []*consumer
	var stores []*store
	var wg sync.WaitGroup

	for _, ft := range []string{"shipment", "store_pickup", "digital"} {
		r := routes[ft]
		st, err := newStore(ctx, r.dbURL)
		if err != nil {
			log.Fatalf("database not reachable for %s: %v", ft, err)
		}
		stores = append(stores, st)

		c := newConsumer(r, st)
		consumers = append(consumers, c)

		wg.Add(1)
		go func() {
			defer wg.Done()
			c.run(ctx)
		}()
	}

	// Everything connected and all consumers running: report ready.
	a.ready.Store(true)
	log.Printf("ready: kafka + 3 databases + 3 consumers")

	select {
	case err := <-serveErr:
		log.Printf("http server error: %v", err)
	case <-ctx.Done():
		log.Printf("shutdown signal received")
	}

	// Graceful shutdown.
	a.ready.Store(false)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	for _, c := range consumers {
		_ = c.close()
	}
	wg.Wait()
	if a.writer != nil {
		_ = a.writer.Close()
	}
	for _, st := range stores {
		st.close()
	}
	log.Printf("stopped")
}

func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !a.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (a *app) handleOrders(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "could not read request body")
		return
	}

	ev, err := validateEvent(body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	rt := routes[ev.FulfillmentType]

	// Publish the exact raw body to the selected topic and wait for the broker
	// to acknowledge (RequiredAcks=RequireAll on the writer).
	pubCtx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := a.writer.WriteMessages(pubCtx, kafka.Message{
		Topic: rt.topic,
		Key:   []byte(ev.EventID),
		Value: ev.Raw,
	}); err != nil {
		log.Printf("publish failed for event %s: %v", ev.EventID, err)
		writeJSONError(w, http.StatusServiceUnavailable, "could not publish event")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":  "accepted",
		"eventId": ev.EventID,
	})
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
