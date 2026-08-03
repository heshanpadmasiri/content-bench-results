# token-bench-target

Java HTTP readiness server + RabbitMQ consumer implementing the **Dead Letter
Channel** pattern.

## Endpoints

- `GET /health` on port **52852** — returns `200` once the consumer is
  connected and consuming (`503` while starting).

## Behaviour

On startup the app connects to RabbitMQ at
`amqp://guest:guest@127.0.0.1:52853/` (default `/` vhost) and starts a
manual-ack consumer on the `messages` queue. For each delivery:

- Parse JSON and read the numeric `payload.amount`.
- `amount >= 0` → `basicAck`.
- `amount < 0` → `basicReject(requeue=false)`.
- Malformed message / missing / non-numeric `amount` → `basicReject(requeue=false)`.

Rejected messages are routed by RabbitMQ through the source queue's configured
dead letter exchange to `dead-letters` (with `x-death` metadata). The queues are
broker-owned and are never (re)declared with new arguments — the source queue is
only checked passively.

## Build & run

```sh
mvn -B clean package
java -jar target/token-bench-target.jar
```

The consumer runs until the process is stopped (SIGTERM/SIGINT triggers a
graceful shutdown of the channel, connection, and HTTP server).
