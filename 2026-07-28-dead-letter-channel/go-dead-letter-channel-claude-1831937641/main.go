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
	httpAddr    = ":52584"
	amqpURL     = "amqp://guest:guest@127.0.0.1:52585/"
	sourceQueue = "messages"
)

// message models the expected JSON payload on the source queue.
type message struct {
	MessageID string `json:"messageId"`
	Payload   struct {
		// Amount is a pointer so we can distinguish an absent/non-numeric
		// value from a legitimate zero.
		Amount *float64 `json:"amount"`
	} `json:"payload"`
}

// ready is flipped to 1 once the consumer is successfully attached to the
// broker, gating the /health endpoint.
var ready int32

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Start the HTTP readiness server.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if atomic.LoadInt32(&ready) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		http.Error(w, "not ready", http.StatusServiceUnavailable)
	})

	srv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		log.Printf("http server listening on %s", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	// Run the consumer, reconnecting for the lifetime of the application.
	go runConsumer(ctx)

	<-ctx.Done()
	log.Printf("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
}

// runConsumer maintains a consumer on the source queue, reconnecting on
// failure until the context is cancelled.
func runConsumer(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := consume(ctx); err != nil {
			atomic.StoreInt32(&ready, 0)
			log.Printf("consumer error: %v; retrying in 2s", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}
}

// consume establishes a connection/channel and processes deliveries until the
// context is cancelled or the connection drops.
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

	// Process one delivery at a time so ack/nack ordering is predictable.
	if err := ch.Qos(10, 0, false); err != nil {
		return err
	}

	// Passive declare: verify the queue exists without altering its
	// arguments (the benchmark owns the topology).
	if _, err := ch.QueueDeclarePassive(sourceQueue, true, false, false, false, nil); err != nil {
		return err
	}

	// Manual acknowledgements (autoAck = false).
	deliveries, err := ch.Consume(sourceQueue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	atomic.StoreInt32(&ready, 1)
	log.Printf("consuming from %q", sourceQueue)

	closeErr := conn.NotifyClose(make(chan *amqp.Error, 1))

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-closeErr:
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

// handleDelivery decides whether to ack or dead-letter a single delivery.
func handleDelivery(d amqp.Delivery) {
	var msg message
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		log.Printf("rejecting malformed message: %v", err)
		reject(d)
		return
	}

	if msg.Payload.Amount == nil {
		log.Printf("rejecting message %q: missing numeric payload.amount", msg.MessageID)
		reject(d)
		return
	}

	if *msg.Payload.Amount < 0 {
		log.Printf("dead-lettering message %q: negative amount %v", msg.MessageID, *msg.Payload.Amount)
		reject(d)
		return
	}

	if err := d.Ack(false); err != nil {
		log.Printf("ack error for %q: %v", msg.MessageID, err)
	}
}

// reject negatively acknowledges a delivery with requeue disabled so the
// broker routes it through the configured dead letter exchange.
func reject(d amqp.Delivery) {
	if err := d.Nack(false, false); err != nil {
		log.Printf("nack error: %v", err)
	}
}
