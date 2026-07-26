"""Claim Check pattern implemented as two concurrent HTTP services.

Service A (port 55532): strips the userId, stashes it in Redis behind an
opaque messageId, and forwards the claimed message to the intermediary.

Service B (port 55533): receives the claimed message from the intermediary,
restores the userId from Redis, and forwards the rehydrated message to the
final delivery endpoint, deleting the claim only on successful delivery.
"""

import json
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import redis
import requests

# --- Fixed configuration -------------------------------------------------

SERVICE_A_PORT = 55532
SERVICE_B_PORT = 55533

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 55534
REDIS_DB = 0
CLAIM_TTL_SECONDS = 5 * 60  # five-minute TTL

INTERMEDIARY_URL = "http://127.0.0.1:55535/claimed-messages"
FINAL_URL = "http://127.0.0.1:55536/deliveries"

REQUEST_TIMEOUT = 30

# One shared client; redis-py is thread-safe and connects lazily at use time.
_redis = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB,
    decode_responses=True,
)


def claim_key(message_id: str) -> str:
    return f"claim:{message_id}"


# --- Validation helpers --------------------------------------------------


def _is_nonempty_str(value) -> bool:
    return isinstance(value, str) and value != ""


def _valid_service_a_payload(data) -> bool:
    if not isinstance(data, dict):
        return False
    if "messageId" in data or "deliveryAddress" in data:
        return False
    if not _is_nonempty_str(data.get("userId")):
        return False
    if not _is_nonempty_str(data.get("userName")):
        return False
    address = data.get("userAddress")
    if not isinstance(address, dict):
        return False
    for field in ("street", "city", "state", "postalCode", "country"):
        if not _is_nonempty_str(address.get(field)):
            return False
    return True


# --- Downstream relay ----------------------------------------------------


class Unreachable(Exception):
    """Raised when a downstream service cannot be contacted."""


def _forward(url: str, body: dict) -> requests.Response:
    try:
        return requests.post(url, json=body, timeout=REQUEST_TIMEOUT)
    except requests.exceptions.RequestException as exc:
        raise Unreachable(str(exc)) from exc


# --- Service handlers ----------------------------------------------------


def handle_service_a(data) -> "Reply":
    if not _valid_service_a_payload(data):
        return Reply(400, b"", "text/plain")

    user_id = data["userId"]

    # Opaque message id, independent of the user id.
    message_id = f"message-{uuid.uuid4().hex}"
    while message_id == user_id:
        message_id = f"message-{uuid.uuid4().hex}"

    # Store only the userId in Redis with a five-minute TTL.
    _redis.set(claim_key(message_id), user_id, ex=CLAIM_TTL_SECONDS)

    # Build forwarded payload: drop userId, add messageId, keep everything else.
    forwarded = dict(data)
    del forwarded["userId"]
    forwarded["messageId"] = message_id

    try:
        resp = _forward(INTERMEDIARY_URL, forwarded)
    except Unreachable:
        return Reply(502, b"", "text/plain")

    return _relay(resp)


def handle_service_b(data) -> "Reply":
    if not isinstance(data, dict):
        return Reply(400, b"", "text/plain")
    if "userId" in data:
        return Reply(400, b"", "text/plain")
    if not _is_nonempty_str(data.get("messageId")):
        return Reply(400, b"", "text/plain")

    message_id = data["messageId"]
    key = claim_key(message_id)

    user_id = _redis.get(key)
    if user_id is None:
        return Reply(404, b"", "text/plain")

    # Build forwarded payload: drop messageId, restore userId, keep the rest.
    forwarded = dict(data)
    del forwarded["messageId"]
    forwarded["userId"] = user_id

    try:
        resp = _forward(FINAL_URL, forwarded)
    except Unreachable:
        # Retain the claim so the message can be retried.
        return Reply(502, b"", "text/plain")

    if 200 <= resp.status_code < 300:
        # Delete the claim only after a successful delivery.
        _redis.delete(key)

    return _relay(resp)


def _relay(resp: requests.Response) -> "Reply":
    if 200 <= resp.status_code < 300:
        return Reply(202, b"", "text/plain")
    # Relay the exact 4xx/5xx status and body.
    content_type = resp.headers.get("Content-Type", "application/octet-stream")
    return Reply(resp.status_code, resp.content, content_type)


# --- HTTP plumbing -------------------------------------------------------


class Reply:
    __slots__ = ("status", "body", "content_type")

    def __init__(self, status: int, body: bytes, content_type: str):
        self.status = status
        self.body = body
        self.content_type = content_type


def _make_handler(service_fn):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # silence default logging
            pass

        def _send(self, reply: Reply):
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.content_type)
            self.send_header("Content-Length", str(len(reply.body)))
            self.end_headers()
            if reply.body:
                self.wfile.write(reply.body)

        def do_GET(self):
            if self.path == "/health" or self.path.startswith("/health?"):
                body = b'{"status":"ok"}'
                self._send(Reply(200, body, "application/json"))
            else:
                self._send(Reply(404, b"", "text/plain"))

        def do_POST(self):
            if self.path != "/messages" and not self.path.startswith("/messages?"):
                self._send(Reply(404, b"", "text/plain"))
                return

            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""

            try:
                data = json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                self._send(Reply(400, b"", "text/plain"))
                return

            try:
                reply = service_fn(data)
            except Exception:
                reply = Reply(500, b"", "text/plain")
            self._send(reply)

    return Handler


def _serve(port: int, service_fn):
    server = ThreadingHTTPServer(("0.0.0.0", port), _make_handler(service_fn))
    server.serve_forever()


def main():
    threads = [
        threading.Thread(
            target=_serve, args=(SERVICE_A_PORT, handle_service_a), daemon=True
        ),
        threading.Thread(
            target=_serve, args=(SERVICE_B_PORT, handle_service_b), daemon=True
        ),
    ]
    for t in threads:
        t.start()

    print(f"Service A listening on {SERVICE_A_PORT}", flush=True)
    print(f"Service B listening on {SERVICE_B_PORT}", flush=True)

    # Keep the main thread alive while the daemon server threads run.
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
