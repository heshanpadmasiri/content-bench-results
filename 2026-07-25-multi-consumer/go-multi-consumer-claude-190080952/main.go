package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("fatal: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var ready atomic.Bool
	srv := &server{ready: ready.Load}

	// Start the HTTP server immediately so /health is reachable and reports
	// 503 until every dependency is up.
	httpSrv := &http.Server{
		Addr:    httpListenAddr,
		Handler: srv.routes(),
	}
	httpErr := make(chan error, 1)
	go func() {
		log.Printf("HTTP server listening on %s", httpListenAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			httpErr <- err
		}
	}()

	// Bring up dependencies.
	producer, consumers, cleanup, err := setup(ctx, srv)
	if err != nil {
		_ = httpSrv.Close()
		return err
	}
	defer cleanup()

	// Launch consumers.
	var wg sync.WaitGroup
	for _, c := range consumers {
		wg.Add(1)
		go func(c *consumer) {
			defer wg.Done()
			c.run(ctx)
		}(c)
	}

	srv.producer = producer
	ready.Store(true)
	log.Printf("service ready")

	// Wait for shutdown signal or fatal HTTP error.
	select {
	case <-ctx.Done():
		log.Printf("shutdown signal received")
	case err := <-httpErr:
		log.Printf("http server error: %v", err)
		stop()
	}

	// Graceful shutdown.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)

	wg.Wait()
	return nil
}

// setup connects the Kafka producer, database pools, and per-topic consumers,
// verifying each is reachable before returning.
func setup(ctx context.Context, srv *server) (*kgo.Client, []*consumer, func(), error) {
	var closers []func()
	cleanup := func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}

	saslMech := plain.Auth{User: saslUsername, Pass: saslPassword}.AsMechanism()

	// Producer.
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaBootstrap),
		kgo.SASL(saslMech),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	closers = append(closers, producer.Close)

	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := producer.Ping(pingCtx); err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	log.Printf("kafka producer connected")

	// One consumer (db pool + kafka client) per route.
	var consumers []*consumer
	for _, r := range routes {
		pool, err := pgxpool.New(ctx, r.dbURL)
		if err != nil {
			cleanup()
			return nil, nil, nil, err
		}
		closers = append(closers, pool.Close)

		if err := pool.Ping(pingCtx); err != nil {
			cleanup()
			return nil, nil, nil, err
		}
		log.Printf("[%s] database connected", r.fulfillmentType)

		client, err := kgo.NewClient(
			kgo.SeedBrokers(kafkaBootstrap),
			kgo.SASL(saslMech),
			kgo.ConsumerGroup(consumerGroup),
			kgo.ConsumeTopics(r.topic),
			kgo.DisableAutoCommit(),
			kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		)
		if err != nil {
			cleanup()
			return nil, nil, nil, err
		}
		closers = append(closers, client.Close)

		if err := client.Ping(pingCtx); err != nil {
			cleanup()
			return nil, nil, nil, err
		}
		log.Printf("[%s] kafka consumer connected (topic=%s)", r.fulfillmentType, r.topic)

		consumers = append(consumers, &consumer{
			name:   r.fulfillmentType,
			client: client,
			pool:   pool,
		})
	}

	return producer, consumers, cleanup, nil
}
