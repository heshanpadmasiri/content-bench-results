package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// store wraps a pgx connection pool for a single fulfillment database.
type store struct {
	pool *pgxpool.Pool
}

func newStore(ctx context.Context, dbURL string) (*store, error) {
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return &store{pool: pool}, nil
}

func (s *store) ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *store) close() {
	s.pool.Close()
}

// insertEvent stores a validated event idempotently. The full raw event is
// written to the payload column. A duplicate event_id is a no-op so repeated
// delivery leaves exactly one row.
func (s *store) insertEvent(ctx context.Context, ev *fulfillmentEvent) error {
	const q = `
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING`

	_, err := s.pool.Exec(ctx, q,
		ev.EventID,
		ev.OrderID,
		ev.OccurredAt,
		ev.CustomerID,
		ev.TotalAmount.String(),
		ev.Currency,
		ev.Raw,
	)
	return err
}
