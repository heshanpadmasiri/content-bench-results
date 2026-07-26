# token-bench-target

A single Go process implementing the **Claim Check** pattern as two HTTP services.

## Run

```sh
go run .
```

Both listeners start concurrently and keep running:

| Service | Port    | Endpoints                       |
|---------|---------|---------------------------------|
| A       | `52341` | `GET /health`, `POST /messages` |
| B       | `52342` | `GET /health`, `POST /messages` |

## Flow

- **Service A** validates the incoming user payload, generates an opaque
  `messageId`, stores only `userId` in Redis at `claim:<messageId>` (5‑minute
  TTL), swaps `userId` for `messageId` in the body, and POSTs it to the
  intermediary at `http://127.0.0.1:52344/claimed-messages`.
- **Service B** looks up `claim:<messageId>` in Redis (404 if missing), restores
  `userId`, swaps out `messageId`, and POSTs to the final endpoint at
  `http://127.0.0.1:52345/deliveries`. The claim key is deleted only after the
  final endpoint returns 2xx; it is retained on failure so the message can be
  retried.

## Response contract (both services)

- Downstream 2xx → `202 Accepted`, empty body.
- Downstream 4xx/5xx → the exact status and body are relayed.
- Downstream unreachable → `502 Bad Gateway`.

## Dependencies

None beyond the Go standard library. Redis is accessed over a small built‑in
RESP client (`redis.go`) at `127.0.0.1:52343`, DB `0`, no password.
