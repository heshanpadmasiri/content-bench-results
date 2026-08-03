"""Content Enricher HTTP server.

Exposes GET /health and POST /messages on port 60860. Enriches incoming
messages with a user address looked up in PostgreSQL, then forwards the
enriched message to a downstream endpoint.
"""

import json
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

HOST = "0.0.0.0"
PORT = 60860

DB_CONNINFO = (
    "host=127.0.0.1 port=60861 dbname=tokenbench "
    "user=tokenbench password=tokenbench"
)

DOWNSTREAM_URL = "http://127.0.0.1:60862/enriched-messages"
DOWNSTREAM_TIMEOUT = 30


def lookup_address(user_id):
    """Return the address dict for user_id, or None if no row exists.

    Raises on any database failure so the caller can map it to a 503.
    """
    with psycopg.connect(DB_CONNINFO, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT street, city, state, postal_code, country "
                "FROM user_addresses WHERE user_id = %s",
                (user_id,),
            )
            row = cur.fetchone()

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


def forward_downstream(enriched):
    """POST the enriched body downstream.

    Returns a tuple (status, body_bytes) where status is the HTTP status
    to return to the client and body_bytes is the response body to relay.
    """
    data = json.dumps(enriched).encode("utf-8")
    req = urllib.request.Request(
        DOWNSTREAM_URL,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=DOWNSTREAM_TIMEOUT) as resp:
            # Any 2xx -> 202 with empty body.
            resp.read()
            return (202, b"")
    except urllib.error.HTTPError as exc:
        # Downstream returned 4xx/5xx (or other) -> relay status and body.
        body = exc.read()
        return (exc.code, body)
    except urllib.error.URLError:
        # Downstream could not be reached.
        return (502, b"")
    except (ConnectionError, OSError):
        return (502, b"")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # silence default logging
        pass

    def _send(self, status, body=b"", content_type=None):
        self.send_response(status)
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json(self, status, obj):
        body = json.dumps(obj).encode("utf-8")
        self._send(status, body, "application/json")

    def do_GET(self):
        if self.path == "/health" or self.path.split("?")[0] == "/health":
            self._send(200, b'{"status":"ok"}', "application/json")
        else:
            self._send(404)

    def do_POST(self):
        if self.path.split("?")[0] != "/messages":
            self._send(404)
            return

        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""

        # Parse JSON.
        try:
            message = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            self._send_json(400, {"error": "malformed JSON"})
            return

        if not isinstance(message, dict):
            self._send_json(400, {"error": "body must be a JSON object"})
            return

        # Validate user.id.
        user = message.get("user")
        if not isinstance(user, dict):
            self._send_json(400, {"error": "missing or invalid user"})
            return
        user_id = user.get("id")
        if not isinstance(user_id, str) or user_id == "":
            self._send_json(400, {"error": "missing or invalid user.id"})
            return

        # Reject requests that already carry an address.
        if "address" in message:
            self._send_json(400, {"error": "address already present"})
            return
        if "address" in user:
            self._send_json(400, {"error": "user.address already present"})
            return

        # Database lookup.
        try:
            address = lookup_address(user_id)
        except Exception:
            self._send_json(503, {"error": "database unavailable"})
            return

        if address is None:
            self._send_json(404, {"error": "user address not found"})
            return

        # Enrich, preserving every original field and value.
        enriched = dict(message)
        enriched["address"] = address

        status, body = forward_downstream(enriched)
        if status == 202:
            self._send(202)
        else:
            self._send(status, body)


def main():
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Listening on {HOST}:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
