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
	httpAddr    = ":52690"
	amqpURL     = "amqp://guest:guest@127.0.0.1:52691/"
	sourceQueue = "messages"
)

// message models the expected JSON payload on the source queue.
type message struct {
	MessageID string `json:"messageId"`
	Payload   struct {
		// Amount is a pointer so we can distinguish a missing/null field
		// from a legitimate zero value.
		Amount *float64 `json:"amount"`
	} `json:"payload"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// ready flips to true once the consumer is established.
	var ready atomic.Bool

	// Start the HTTP readiness server.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if ready.Load() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("starting"))
	})

	srv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		log.Printf("http server listening on %s", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	// Run the consumer loop until the context is cancelled. It reconnects
	// on connection failures so it keeps consuming for the app's lifetime.
	go runConsumer(ctx, &ready)

	<-ctx.Done()
	log.Println("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
}

// runConsumer keeps a consumer running, reconnecting on failure until ctx is done.
func runConsumer(ctx context.Context, ready *atomic.Bool) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := consume(ctx, ready); err != nil {
			ready.Store(false)
			if ctx.Err() != nil {
				return
			}
			log.Printf("consumer error: %v; reconnecting in 2s", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}
}

// consume establishes a connection/channel, starts consuming, and processes
// deliveries until an error occurs or the context is cancelled.
func consume(ctx context.Context, ready *atomic.Bool) error {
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

	// Fetch a bounded number of unacked messages at a time.
	if err := ch.Qos(20, 0, false); err != nil {
		return err
	}

	// Do NOT redeclare the queue (it is pre-declared with specific args).
	// Consume with manual acknowledgements.
	deliveries, err := ch.Consume(
		sourceQueue,
		"",    // consumer tag (auto-generated)
		false, // autoAck = false -> manual acks
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,   // args
	)
	if err != nil {
		return err
	}

	ready.Store(true)
	log.Printf("consuming from %q", sourceQueue)

	closeCh := conn.NotifyClose(make(chan *amqp.Error, 1))

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-closeCh:
			if err != nil {
				return err
			}
			return errors.New("connection closed")
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			handleDelivery(d)
		}
	}
}

// handleDelivery applies the dead letter channel logic to a single message.
func handleDelivery(d amqp.Delivery) {
	var msg message
	if err := json.Unmarshal(d.Body, &msg); err != nil || msg.Payload.Amount == nil {
		// Malformed JSON or missing numeric amount: reject without requeue so
		// RabbitMQ routes it via the configured dead letter exchange.
		if err := d.Nack(false, false); err != nil {
			log.Printf("nack (malformed) failed: %v", err)
		}
		return
	}

	if *msg.Payload.Amount < 0 {
		// Negative amount: reject without requeue -> dead lettered.
		if err := d.Nack(false, false); err != nil {
			log.Printf("nack (negative) failed: %v", err)
		}
		return
	}

	// Zero or positive amount: acknowledge.
	if err := d.Ack(false); err != nil {
		log.Printf("ack failed: %v", err)
	}
}
