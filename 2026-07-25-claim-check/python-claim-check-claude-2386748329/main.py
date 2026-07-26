"""Claim Check pattern implemented as two concurrent HTTP services.

Service A (port 55752): accepts a user message, stores the userId in Redis
under an opaque messageId, strips the userId, and forwards the message to the
intermediary.

Service B (port 55753): receives a message with a messageId, restores the
original userId from Redis, forwards to the final endpoint, and deletes the
claim only after a successful (2xx) delivery.
"""

from __future__ import annotations

import json
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import redis
import requests

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SERVICE_A_PORT = 55752
SERVICE_B_PORT = 55753

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 55754
REDIS_DB = 0

CLAIM_TTL_SECONDS = 5 * 60  # five minutes
CLAIM_KEY_PREFIX = "claim:"

INTERMEDIARY_URL = "http://127.0.0.1:55755/claimed-messages"
FINAL_URL = "http://127.0.0.1:55756/deliveries"

DOWNSTREAM_TIMEOUT = 30  # seconds

# A single Redis client (thread-safe connection pool) shared by both services.
redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB,
    decode_responses=True,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _is_non_empty_str(value: object) -> bool:
    return isinstance(value, str) and value.strip() != ""


def _claim_key(message_id: str) -> str:
    return f"{CLAIM_KEY_PREFIX}{message_id}"


def _generate_message_id(user_id: str) -> str:
    """Generate an opaque message id not derived from / equal to user_id."""
    while True:
        candidate = f"message-{secrets.token_hex(16)}"
        if candidate != user_id and user_id not in candidate:
            return candidate


def _forward(url: str, body: dict) -> tuple[str, int, bytes, dict] | None:
    """POST body to url. Returns (kind, status, content, headers).

    kind is one of: "response" (got an HTTP response) — caller inspects status;
    returns None when the downstream cannot be reached.
    """
    try:
        resp = requests.post(url, json=body, timeout=DOWNSTREAM_TIMEOUT)
    except requests.RequestException:
        return None
    return ("response", resp.status_code, resp.content, dict(resp.headers))


class _JSONError(Exception):
    """Raised to signal a specific HTTP status should be returned to caller."""

    def __init__(self, status: int, message: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.message = message


# ---------------------------------------------------------------------------
# Base request handler
# ---------------------------------------------------------------------------


class _BaseHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # Silence default noisy logging.
    def log_message(self, *args, **kwargs) -> None:  # noqa: D401, ANN002, ANN003
        pass

    # -- low level response helpers -------------------------------------

    def _send(self, status: int, body: bytes = b"", content_type: str | None = None) -> None:
        self.send_response(status)
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_relay(self, status: int, body: bytes, headers: dict) -> None:
        self.send_response(status)
        content_type = headers.get("Content-Type") or headers.get("content-type")
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise _JSONError(400, "invalid JSON")
        if not isinstance(parsed, dict):
            raise _JSONError(400, "expected JSON object")
        return parsed

    def _relay_downstream(self, url: str, body: dict) -> None:
        """Forward body to url and translate the outcome into our response."""
        result = _forward(url, body)
        if result is None:
            # Downstream unreachable.
            self._send(502)
            return
        _kind, status, content, headers = result
        if 200 <= status < 300:
            # Any 2xx from downstream -> 202 with empty body.
            self._send(202)
        else:
            # Relay 4xx / 5xx exactly.
            self._send_relay(status, content, headers)

    # -- routing ---------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._send(200, b'{"status":"ok"}', "application/json")
        else:
            self._send(404)

    def do_POST(self) -> None:  # noqa: N802
        if self.path == "/messages":
            try:
                payload = self._read_json()
            except _JSONError as exc:
                self._send(exc.status)
                return
            try:
                self.handle_messages(payload)
            except _JSONError as exc:
                self._send(exc.status)
        else:
            self._send(404)

    # Overridden by subclasses.
    def handle_messages(self, payload: dict) -> None:  # pragma: no cover
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Service A
# ---------------------------------------------------------------------------


class ServiceAHandler(_BaseHandler):
    def handle_messages(self, payload: dict) -> None:
        # Reject payloads already carrying reserved top-level fields.
        if "messageId" in payload or "deliveryAddress" in payload:
            raise _JSONError(400, "unexpected reserved field")

        user_id = payload.get("userId")
        user_name = payload.get("userName")
        address = payload.get("userAddress")

        if not _is_non_empty_str(user_id):
            raise _JSONError(400, "invalid userId")
        if not _is_non_empty_str(user_name):
            raise _JSONError(400, "invalid userName")
        if not isinstance(address, dict):
            raise _JSONError(400, "invalid userAddress")
        for field in ("street", "city", "state", "postalCode", "country"):
            if not _is_non_empty_str(address.get(field)):
                raise _JSONError(400, f"invalid userAddress.{field}")

        message_id = _generate_message_id(user_id)

        # Store only the original userId in Redis with a 5-minute TTL.
        redis_client.set(_claim_key(message_id), user_id, ex=CLAIM_TTL_SECONDS)

        # Build the forwarded object: drop userId, add messageId, keep the rest.
        forwarded = dict(payload)
        forwarded.pop("userId", None)
        forwarded["messageId"] = message_id

        self._relay_downstream(INTERMEDIARY_URL, forwarded)


# ---------------------------------------------------------------------------
# Service B
# ---------------------------------------------------------------------------


class ServiceBHandler(_BaseHandler):
    def handle_messages(self, payload: dict) -> None:
        if "userId" in payload:
            raise _JSONError(400, "unexpected userId")

        message_id = payload.get("messageId")
        if not _is_non_empty_str(message_id):
            raise _JSONError(400, "invalid messageId")

        key = _claim_key(message_id)
        user_id = redis_client.get(key)
        if user_id is None:
            self._send(404)
            return

        # Restore userId, drop messageId, keep the rest.
        forwarded = dict(payload)
        forwarded.pop("messageId", None)
        forwarded["userId"] = user_id

        result = _forward(FINAL_URL, forwarded)
        if result is None:
            # Final endpoint unreachable -> 502, keep the claim for retry.
            self._send(502)
            return

        _kind, status, content, headers = result
        if 200 <= status < 300:
            # Delete the claim only after a successful delivery.
            redis_client.delete(key)
            self._send(202)
        else:
            # Delivery failed: retain the claim, relay the exact status/body.
            self._send_relay(status, content, headers)


# ---------------------------------------------------------------------------
# Server bootstrap
# ---------------------------------------------------------------------------


def _serve(port: int, handler_cls: type[_BaseHandler]) -> None:
    server = ThreadingHTTPServer(("0.0.0.0", port), handler_cls)
    server.serve_forever()


def main() -> None:
    thread_a = threading.Thread(
        target=_serve, args=(SERVICE_A_PORT, ServiceAHandler), daemon=True
    )
    thread_b = threading.Thread(
        target=_serve, args=(SERVICE_B_PORT, ServiceBHandler), daemon=True
    )
    thread_a.start()
    thread_b.start()

    # Keep the main thread alive while the daemon server threads run.
    thread_a.join()
    thread_b.join()


if __name__ == "__main__":
    main()
