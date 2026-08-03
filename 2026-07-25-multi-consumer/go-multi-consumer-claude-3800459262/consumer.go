package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// consumer reads from one topic and persists events into one database.
type consumer struct {
	route  route
	reader *kafka.Reader
	store  *store
}

func newConsumer(r route, st *store) *consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBootstrap},
		GroupID:        kafkaGroupID,
		Topic:          r.topic,
		Dialer:         newDialer(),
		CommitInterval: 0, // 0 => commits are explicit via CommitMessages
		MinBytes:       1,
		MaxBytes:       10 << 20,
	})
	return &consumer{route: r, reader: reader, store: st}
}

// run consumes messages until ctx is cancelled. Offsets are committed only
// after the database write succeeds; database failures are retried so no event
// is lost.
func (c *consumer) run(ctx context.Context) {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("[%s] fetch error: %v", c.route.fulfillmentType, err)
			if !sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}

		ev, verr := validateEvent(m.Value)
		if verr != nil {
			// A message that cannot be decoded can never be stored; skip it
			// rather than blocking the partition forever.
			log.Printf("[%s] skipping invalid message (offset %d): %v", c.route.fulfillmentType, m.Offset, verr)
			c.commit(ctx, m)
			continue
		}

		if !c.persistWithRetry(ctx, ev) {
			return // context cancelled mid-retry; do not commit
		}
		c.commit(ctx, m)
	}
}

// persistWithRetry inserts the event, retrying transient database failures
// until it succeeds or the context is cancelled. Returns false if cancelled.
func (c *consumer) persistWithRetry(ctx context.Context, ev *fulfillmentEvent) bool {
	backoff := 200 * time.Millisecond
	const maxBackoff = 5 * time.Second
	for {
		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := c.store.insertEvent(opCtx, ev)
		cancel()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.Printf("[%s] db insert failed for event %s, retrying: %v", c.route.fulfillmentType, ev.EventID, err)
		if !sleepCtx(ctx, backoff) {
			return false
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (c *consumer) commit(ctx context.Context, m kafka.Message) {
	// Commit using a context that survives shutdown so a completed write is not
	// re-processed on restart.
	commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.reader.CommitMessages(commitCtx, m); err != nil {
		log.Printf("[%s] commit error (offset %d): %v", c.route.fulfillmentType, m.Offset, err)
	}
}

func (c *consumer) close() error {
	return c.reader.Close()
}

// sleepCtx sleeps for d or until ctx is done. Returns false if ctx ended.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
