package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	httpAddr    = ":52770"
	amqpURL     = "amqp://guest:guest@127.0.0.1:52771/"
	sourceQueue = "messages"
)

// message models the expected JSON delivery shape.
type message struct {
	MessageID string `json:"messageId"`
	Payload   struct {
		// Amount is a pointer so we can distinguish a missing/non-numeric
		// field from a legitimate zero value.
		Amount *float64 `json:"amount"`
	} `json:"payload"`
}

// ready tracks whether the AMQP consumer has been successfully started at
// least once, gating the HTTP readiness endpoint.
var ready atomic.Bool

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Start the HTTP readiness server.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	srv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()
	log.Printf("http server listening on %s", httpAddr)

	// Run the consumer until the context is cancelled. runConsumer reconnects
	// on failure so the app keeps consuming for its whole lifetime.
	go runConsumer(ctx)

	<-ctx.Done()
	log.Printf("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

// runConsumer maintains a connection to RabbitMQ and consumes deliveries,
// reconnecting with a small backoff if the connection or channel drops.
func runConsumer(ctx context.Context) {
	for ctx.Err() == nil {
		if err := consume(ctx); err != nil {
			log.Printf("consumer error: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// consume opens a connection/channel and processes deliveries until the
// context is cancelled or the channel closes.
func consume(ctx context.Context) error {
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	// Process one delivery at a time for predictable back-pressure.
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}

	// Manual acknowledgements (autoAck = false).
	deliveries, err := ch.Consume(
		sourceQueue, // queue
		"",          // consumer tag
		false,       // autoAck
		false,       // exclusive
		false,       // noLocal
		false,       // noWait
		nil,         // args
	)
	if err != nil {
		return err
	}

	ready.Store(true)
	log.Printf("consuming from %q", sourceQueue)

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			handleDelivery(d)
		}
	}
}

// handleDelivery applies the dead letter channel routing rules to a single
// delivery.
func handleDelivery(d amqp.Delivery) {
	var msg message
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		// Malformed JSON: reject without requeue so it is dead lettered.
		log.Printf("rejecting malformed message: %v", err)
		_ = d.Nack(false, false)
		return
	}

	if msg.Payload.Amount == nil {
		// Missing or non-numeric amount: reject without requeue.
		log.Printf("rejecting message %q: missing numeric payload.amount", msg.MessageID)
		_ = d.Nack(false, false)
		return
	}

	if *msg.Payload.Amount < 0 {
		// Negative amount: reject without requeue -> dead letter exchange.
		log.Printf("dead-lettering message %q: negative amount %v", msg.MessageID, *msg.Payload.Amount)
		_ = d.Nack(false, false)
		return
	}

	// Zero or positive amount: acknowledge.
	if err := d.Ack(false); err != nil {
		log.Printf("ack failed for %q: %v", msg.MessageID, err)
	}
}
