package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

// consumer owns one Kafka client (subscribed to a single topic) and the pgx
// pool for that route's database.
type consumer struct {
	name   string
	client *kgo.Client
	pool   *pgxpool.Pool
}

// run polls the topic and processes records until ctx is cancelled. Offsets are
// committed only after a record's database write succeeds; database failures are
// retried indefinitely so no event is lost.
func (c *consumer) run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		fetches := c.client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				if errors.Is(e.Err, context.Canceled) {
					return
				}
				log.Printf("[%s] fetch error (topic=%s partition=%d): %v", c.name, e.Topic, e.Partition, e.Err)
			}
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			if ctx.Err() != nil {
				return
			}
			c.process(ctx, rec)
		}
	}
}

// process validates and persists a single record, retrying database failures,
// then commits the record's offset.
func (c *consumer) process(ctx context.Context, rec *kgo.Record) {
	ev, err := parseAndValidate(rec.Value)
	if err != nil {
		// Invalid payloads cannot be persisted; skip and commit so the consumer
		// does not stall on a poison record.
		log.Printf("[%s] skipping invalid record (offset=%d): %v", c.name, rec.Offset, err)
		c.commit(ctx, rec)
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.insert(ctx, ev); err != nil {
			log.Printf("[%s] db insert failed for event %s, retrying: %v", c.name, ev.EventID, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		break
	}

	c.commit(ctx, rec)
}

// insert writes the event idempotently. event_id is the primary key, so a
// duplicate delivery leaves exactly one row.
func (c *consumer) insert(ctx context.Context, ev *event) error {
	const q = `
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING`

	opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := c.pool.Exec(opCtx, q,
		ev.EventID,
		ev.OrderID,
		ev.OccurredAt,
		ev.CustomerID,
		ev.TotalAmount.String(),
		ev.Currency,
		[]byte(ev.Raw),
	)
	return err
}

func (c *consumer) commit(ctx context.Context, rec *kgo.Record) {
	// Use a fresh context so a shutdown-cancelled ctx still lets us commit
	// already-persisted work.
	commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.client.CommitRecords(commitCtx, rec); err != nil {
		log.Printf("[%s] commit failed (offset=%d): %v", c.name, rec.Offset, err)
	}
}
