package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// store wraps the connection pool for one route's PostgreSQL database.
type store struct {
	pool *pgxpool.Pool
}

func newStore(ctx context.Context, url string) (*store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	return &store{pool: pool}, nil
}

func (s *store) ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// insertEvent persists an event idempotently. event_id is the primary key, so a
// duplicate delivery leaves exactly one row (ON CONFLICT DO NOTHING). The full
// original document is stored in the payload column.
func (s *store) insertEvent(ctx context.Context, ev event) error {
	const q = `
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES
    ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING`

	// Encode totalAmount exactly (no float rounding) via pgtype.Numeric.
	var amount pgtype.Numeric
	if err := amount.Scan(ev.TotalAmount.String()); err != nil {
		return fmt.Errorf("encode totalAmount: %w", err)
	}

	_, err := s.pool.Exec(ctx, q,
		ev.EventID,
		ev.OrderID,
		ev.OccurredAt,
		ev.CustomerID,
		amount,
		ev.Currency,
		[]byte(ev.Raw),
	)
	return err
}

func (s *store) close() {
	s.pool.Close()
}
