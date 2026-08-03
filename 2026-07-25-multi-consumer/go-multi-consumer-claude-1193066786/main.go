package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	rootCtx, stop := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var ready atomic.Bool

	// --- Producer -----------------------------------------------------------
	prod := newProducer()
	defer prod.close()

	// --- HTTP server (starts immediately; /health reports not-ready until the
	// dependencies below finish coming up) ----------------------------------
	srv := newServer(prod, &ready)
	httpServer := &http.Server{Addr: httpAddr, Handler: srv.routes()}
	go func() {
		log.Printf("http: listening on %s", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server failed: %v", err)
		}
	}()

	// --- Databases ----------------------------------------------------------
	stores := make(map[string]*store, len(routes))
	for _, r := range routes {
		st, err := connectStore(rootCtx, r)
		if err != nil {
			log.Fatalf("db[%s]: %v", r.fulfillmentType, err)
		}
		stores[r.fulfillmentType] = st
		defer st.close()
	}
	log.Printf("db: all %d databases connected", len(stores))

	// --- Kafka reachability -------------------------------------------------
	if err := waitForKafka(rootCtx); err != nil {
		log.Fatalf("kafka: %v", err)
	}
	log.Printf("kafka: broker reachable at %s", kafkaBroker)

	// --- Consumers ----------------------------------------------------------
	var wg sync.WaitGroup
	consumers := make([]*consumer, 0, len(routes))
	for _, r := range routes {
		c := newConsumer(r, stores[r.fulfillmentType])
		consumers = append(consumers, c)
		wg.Add(1)
		go func(c *consumer) {
			defer wg.Done()
			c.run(rootCtx)
		}(c)
	}
	// Wait for every consumer goroutine to enter its fetch loop.
	for _, c := range consumers {
		select {
		case <-c.ready:
		case <-rootCtx.Done():
			log.Printf("shutdown before consumers ready")
			shutdown(httpServer, consumers, &wg)
			return
		}
	}
	log.Printf("consumers: all %d running", len(consumers))

	// Everything is up: report ready.
	ready.Store(true)
	log.Printf("service ready")

	<-rootCtx.Done()
	log.Printf("shutting down")
	shutdown(httpServer, consumers, &wg)
}

// connectStore opens a pool and pings it, retrying until it succeeds or ctx ends.
func connectStore(ctx context.Context, r route) (*store, error) {
	st, err := newStore(ctx, r.postgresURL)
	if err != nil {
		return nil, err
	}
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := st.ping(pingCtx)
		cancel()
		if err == nil {
			return st, nil
		}
		if ctx.Err() != nil {
			st.close()
			return nil, ctx.Err()
		}
		log.Printf("db[%s]: not ready, retrying: %v", r.fulfillmentType, err)
		if !sleepCtx(ctx, time.Second) {
			st.close()
			return nil, ctx.Err()
		}
	}
}

// waitForKafka dials the broker (authenticating with SASL) and reads metadata,
// retrying until it succeeds or ctx ends.
func waitForKafka(ctx context.Context) error {
	dialer := &kafka.Dialer{
		Timeout:       10 * time.Second,
		DualStack:     true,
		SASLMechanism: plain.Mechanism{Username: kafkaUsername, Password: kafkaPassword},
	}
	for {
		dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		conn, err := dialer.DialContext(dialCtx, "tcp", kafkaBroker)
		if err == nil {
			_, err = conn.ReadPartitions()
			conn.Close()
		}
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("kafka: not ready, retrying: %v", err)
		if !sleepCtx(ctx, time.Second) {
			return ctx.Err()
		}
	}
}

func shutdown(httpServer *http.Server, consumers []*consumer, wg *sync.WaitGroup) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
	for _, c := range consumers {
		_ = c.close()
	}
	wg.Wait()
}
