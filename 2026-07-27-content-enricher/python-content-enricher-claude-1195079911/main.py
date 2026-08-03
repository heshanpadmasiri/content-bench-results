"""Content Enricher HTTP service.

Exposes:
  - GET  /health   -> 200 when ready
  - POST /messages -> enriches an incoming message with the user's address
                      looked up in PostgreSQL, then forwards it downstream.
"""

import json
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

# --- Fixed configuration -------------------------------------------------

HOST = "0.0.0.0"
PORT = 60672

DB_CONNINFO = (
    "host=127.0.0.1 port=60673 dbname=tokenbench "
    "user=tokenbench password=tokenbench"
)

DOWNSTREAM_URL = "http://127.0.0.1:60674/enriched-messages"


# --- Errors --------------------------------------------------------------


class RequestError(Exception):
    """Raised to short-circuit request handling with a specific status."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


# --- Core logic ----------------------------------------------------------


def lookup_address(user_id: str):
    """Return the address dict for user_id, or None if no row exists.

    Raises RequestError(503) if the database cannot be queried.
    """
    try:
        with psycopg.connect(DB_CONNINFO, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT street, city, state, postal_code, country "
                    "FROM user_addresses WHERE user_id = %s",
                    (user_id,),
                )
                row = cur.fetchone()
    except Exception as exc:  # noqa: BLE001 - any DB failure -> 503
        raise RequestError(503, f"database error: {exc}") from exc

    if row is None:
        return None

    street, city, state, postal_code, country = row
    return {
        "street": street,
        "city": city,
        "state": state,
        "postalCode": postal_code,
        "country": country,
    }


def enrich_message(body: dict) -> dict:
    """Validate the incoming message and produce the enriched message.

    Raises RequestError for validation (400), not-found (404) and
    database (503) failures.
    """
    if not isinstance(body, dict):
        raise RequestError(400, "request body must be a JSON object")

    user = body.get("user")
    if not isinstance(user, dict):
        raise RequestError(400, "missing or invalid 'user' object")

    user_id = user.get("id")
    if not isinstance(user_id, str) or user_id == "":
        raise RequestError(400, "missing or invalid 'user.id'")

    if "address" in body:
        raise RequestError(400, "request already contains a top-level 'address'")

    if "address" in user:
        raise RequestError(400, "request already contains a nested 'user.address'")

    address = lookup_address(user_id)
    if address is None:
        raise RequestError(404, "no address found for user")

    enriched = dict(body)
    enriched["address"] = address
    return enriched


def deliver_downstream(enriched: dict):
    """POST the enriched body downstream and return (status, body_bytes).

    Raises RequestError(502) if the downstream cannot be reached.
    """
    data = json.dumps(enriched).encode("utf-8")
    req = urllib.request.Request(
        DOWNSTREAM_URL,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        # Downstream responded with a real 4xx/5xx status; relay it.
        return exc.code, exc.read()
    except Exception as exc:  # noqa: BLE001
        # Any other failure (connection refused, timeout, connection reset
        # mid-exchange such as http.client.RemoteDisconnected, DNS, etc.)
        # means we could not obtain a response -> downstream unreachable.
        raise RequestError(502, f"downstream unreachable: {exc}") from exc


# --- HTTP handler --------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # noqa: D401 - silence default logging
        pass

    def _send(self, status: int, body: bytes = b"", content_type: str | None = None):
        self.send_response(status)
        if content_type is not None and body:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json(self, status: int, obj):
        self._send(status, json.dumps(obj).encode("utf-8"), "application/json")

    def do_GET(self):
        if self.path == "/health" or self.path.startswith("/health?"):
            self._send_json(200, {"status": "ok"})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/messages" and not self.path.startswith("/messages?"):
            self._send_json(404, {"error": "not found"})
            return

        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""

        try:
            try:
                body = json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError) as exc:
                raise RequestError(400, f"malformed JSON: {exc}") from exc

            enriched = enrich_message(body)
            status, resp_body = deliver_downstream(enriched)
        except RequestError as exc:
            self._send_json(exc.status, {"error": exc.message})
            return
        except Exception as exc:  # noqa: BLE001 - never drop the connection
            self._send_json(500, {"error": f"internal error: {exc}"})
            return

        if 200 <= status < 300:
            # Downstream accepted; report acceptance with an empty body.
            self._send(202)
        else:
            # Relay the downstream 4xx/5xx status and body verbatim.
            self._send(status, resp_body)


def main():
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Listening on http://{HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
