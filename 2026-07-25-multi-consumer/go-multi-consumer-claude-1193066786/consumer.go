package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// consumer reads records from one topic, validates and persists each into that
// route's database, and commits the Kafka offset only after the database write
// succeeds. It marks itself ready once the reader has joined the group.
type consumer struct {
	route  route
	reader *kafka.Reader
	store  *store
	ready  chan struct{} // closed once the consumer is running
}

func newConsumer(r route, st *store) *consumer {
	mechanism := plain.Mechanism{
		Username: kafkaUsername,
		Password: kafkaPassword,
	}
	dialer := &kafka.Dialer{
		Timeout:       10 * time.Second,
		DualStack:     true,
		SASLMechanism: mechanism,
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{kafkaBroker},
		GroupID:     consumerGroup,
		Topic:       r.topic,
		Dialer:      dialer,
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	return &consumer{
		route:  r,
		reader: reader,
		store:  st,
		ready:  make(chan struct{}),
	}
}

// run consumes until ctx is cancelled. FetchMessage does not auto-commit; the
// offset is committed only after insertEvent succeeds, and DB failures are
// retried so no event is lost.
func (c *consumer) run(ctx context.Context) {
	c.signalReady()
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("consumer[%s]: fetch error: %v", c.route.topic, err)
			// Transient fetch error; back off and retry.
			if !sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}

		if err := c.process(ctx, msg); err != nil {
			// ctx cancelled mid-processing; do not commit, offset is retained.
			return
		}

		if err := c.commit(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("consumer[%s]: commit error: %v", c.route.topic, err)
		}
	}
}

// process validates and persists a single record, retrying DB failures until it
// succeeds or ctx is cancelled. Records that fail validation are skipped (and
// their offset committed) because retrying a malformed record can never succeed.
func (c *consumer) process(ctx context.Context, msg kafka.Message) error {
	ev, err := parseAndValidate(msg.Value)
	if err != nil {
		log.Printf("consumer[%s]: dropping invalid record (offset %d): %v",
			c.route.topic, msg.Offset, err)
		return nil
	}

	for {
		if err := c.store.insertEvent(ctx, ev); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("consumer[%s]: db insert failed for %s, retrying: %v",
				c.route.topic, ev.EventID, err)
			if !sleepCtx(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		return nil
	}
}

// commit commits the offset, retrying transient failures.
func (c *consumer) commit(ctx context.Context, msg kafka.Message) error {
	for {
		err := c.reader.CommitMessages(ctx, msg)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		log.Printf("consumer[%s]: commit failed, retrying: %v", c.route.topic, err)
		if !sleepCtx(ctx, time.Second) {
			return err
		}
	}
}

func (c *consumer) signalReady() {
	select {
	case <-c.ready:
	default:
		close(c.ready)
	}
}

func (c *consumer) close() error {
	return c.reader.Close()
}

// sleepCtx sleeps for d unless ctx is cancelled first. Returns false if ctx was
// cancelled.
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
