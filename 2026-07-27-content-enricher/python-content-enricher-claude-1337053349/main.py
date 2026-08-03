"""Content Enricher HTTP server.

Exposes:
  GET  /health    -> readiness check
  POST /messages  -> enrich an incoming message with the user's address
                     (looked up in PostgreSQL) and forward it downstream.

Both endpoints are served on port 60941.
"""

import json
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row

PORT = 60941

DB_CONNINFO = (
    "host=127.0.0.1 port=60942 dbname=tokenbench "
    "user=tokenbench password=tokenbench"
)

DOWNSTREAM_URL = "http://127.0.0.1:60943/enriched-messages"


def lookup_address(user_id):
    """Return the address dict for a user, or None if no row exists.

    Raises on any database failure so the caller can respond with 503.
    """
    with psycopg.connect(DB_CONNINFO, connect_timeout=5) as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT street, city, state, postal_code, country "
                "FROM user_addresses WHERE user_id = %s",
                (user_id,),
            )
            row = cur.fetchone()

    if row is None:
        return None

    return {
        "street": row["street"],
        "city": row["city"],
        "state": row["state"],
        "postalCode": row["postal_code"],
        "country": row["country"],
    }


def forward_downstream(enriched):
    """POST the enriched body downstream.

    Returns (status_code, body_bytes). Raises URLError if unreachable.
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
        # 4xx / 5xx from downstream: relay status and body.
        return exc.code, exc.read()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # silence default request logging
        pass

    def _send(self, status, body=b"", content_type="application/json"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(status)
        if body:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json_error(self, status, message):
        self._send(status, json.dumps({"error": message}))

    def do_GET(self):
        if self.path == "/health" or self.path.split("?")[0] == "/health":
            self._send(200, json.dumps({"status": "ok"}))
        else:
            self._send_json_error(404, "not found")

    def do_POST(self):
        path = self.path.split("?")[0]
        if path != "/messages":
            self._send_json_error(404, "not found")
            return

        # Read body.
        try:
            length = int(self.headers.get("Content-Length", 0))
        except (TypeError, ValueError):
            length = 0
        raw = self.rfile.read(length) if length > 0 else b""

        # Parse JSON.
        try:
            message = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            self._send_json_error(400, "malformed JSON")
            return

        if not isinstance(message, dict):
            self._send_json_error(400, "body must be a JSON object")
            return

        # Validate user.id.
        user = message.get("user")
        if not isinstance(user, dict):
            self._send_json_error(400, "missing or invalid user")
            return
        user_id = user.get("id")
        if not isinstance(user_id, str) or user_id == "":
            self._send_json_error(400, "missing or invalid user.id")
            return

        # Reject if address already present (top-level or nested).
        if "address" in message:
            self._send_json_error(400, "address already present")
            return
        if "address" in user:
            self._send_json_error(400, "user.address already present")
            return

        # Database lookup.
        try:
            address = lookup_address(user_id)
        except Exception:
            self._send_json_error(503, "database unavailable")
            return

        if address is None:
            self._send_json_error(404, "user address not found")
            return

        # Enrich (preserve all original fields).
        enriched = dict(message)
        enriched["address"] = address

        # Forward downstream.
        try:
            status, body = forward_downstream(enriched)
        except urllib.error.URLError:
            self._send_json_error(502, "downstream unreachable")
            return
        except Exception:
            self._send_json_error(502, "downstream unreachable")
            return

        if 200 <= status < 300:
            self._send(202)
        else:
            # Relay downstream status and body.
            self._send(status, body, content_type="application/json")


def main():
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"Listening on port {PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
