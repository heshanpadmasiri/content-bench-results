# token-bench-target

Asynchronous multi-consumer order fulfillment service.

## Endpoints (port 64390)

- `GET /health` — 200 only after Kafka, all 3 databases, and all 3 consumers are ready (503 until then).
- `POST /orders` — validates the JSON event, publishes the exact raw body to the topic
  selected by `fulfillmentType` (keyed by `eventId`), waits for the broker ack, and returns
  `202 {"status":"accepted","eventId":"..."}`. Invalid bodies return `400` (no publish);
  if Kafka cannot acknowledge, returns `503`.

## Routing

| `fulfillmentType` | Kafka topic                        | Database        |
| ----------------- | ---------------------------------- | --------------- |
| `shipment`        | `orders.fulfillment.shipment.v1`   | `shipment_ops`  |
| `store_pickup`    | `orders.fulfillment.pickup.v1`     | `pickup_ops`    |
| `digital`         | `orders.fulfillment.digital.v1`    | `digital_ops`   |

## Consumers

Three consumers (one per topic) run under group `token-bench-multi-consumer`. Each decodes
and validates a record, inserts it into `fulfillment_events` (full event stored in `payload`),
and commits the Kafka offset only after the DB write succeeds. Inserts use
`ON CONFLICT (event_id) DO NOTHING`, so repeated delivery is idempotent. DB failures are
retried with backoff so no event is lost.

## Build / run

```sh
go build -o token-bench-target .
./token-bench-target
```

Kafka (`SASL_PLAINTEXT`/`PLAIN`) and PostgreSQL connection settings are in `config.go`.
