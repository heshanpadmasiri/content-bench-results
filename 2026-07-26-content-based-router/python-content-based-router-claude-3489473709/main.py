"""Content-Based Router HTTP server.

Exposes:
  GET  /health   -> readiness probe (200)
  POST /messages -> routes by ``messageType`` to a backend origin.

Listens on the fixed port 57593. Uses only the Python standard library.
"""

from __future__ import annotations

import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

PORT = 57593

# messageType -> backend origin
BACKENDS = {
    "order": "http://127.0.0.1:57594",
    "invoice": "http://127.0.0.1:57595",
}

VALID_MESSAGE_TYPES = frozenset(BACKENDS)

# Hop-by-hop headers must not be forwarded (RFC 7230 section 6.1). ``host`` and
# ``content-length`` are also stripped because they are recomputed per hop.
HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
    }
)


def _filter_headers(items):
    """Return only end-to-end headers from an iterable of (name, value).

    Beyond the always-hop-by-hop set, RFC 7230 section 6.1 requires that any
    header named in a ``Connection`` field value is also treated as hop-by-hop
    and removed before forwarding.
    """
    items = list(items)

    drop = set(HOP_BY_HOP)
    for name, value in items:
        if name.lower() == "connection":
            for token in value.split(","):
                token = token.strip().lower()
                if token:
                    drop.add(token)

    return [(name, value) for name, value in items if name.lower() not in drop]


def _validate(payload):
    """Return True if ``payload`` satisfies the input schema."""
    if not isinstance(payload, dict):
        return False
    message_type = payload.get("messageType")
    if not isinstance(message_type, str):
        return False
    return message_type in VALID_MESSAGE_TYPES


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "token-bench-target/0.1"

    def log_message(self, *args):  # noqa: D401 - silence default stderr logging
        pass

    # -- endpoints ---------------------------------------------------------

    def do_GET(self):
        if urlsplit(self.path).path == "/health":
            self._send_json(200, {"status": "ok"})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        if urlsplit(self.path).path != "/messages":
            self._send_json(404, {"error": "not found"})
            return

        body = self._read_body()

        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            self._send_json(400, {"error": "invalid JSON"})
            return

        if not _validate(payload):
            self._send_json(400, {"error": "schema validation failed"})
            return

        origin = BACKENDS[payload["messageType"]]
        self._proxy(origin, body)

    # -- helpers -----------------------------------------------------------

    def _read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length > 0 else b""

    def _proxy(self, origin, body):
        split = urlsplit(origin)
        conn = http.client.HTTPConnection(split.hostname, split.port, timeout=30)

        try:
            # Low-level API so we control exactly which headers are sent.
            # ``skip_accept_encoding`` prevents an injected Accept-Encoding;
            # http.client still sets a correct per-hop Host for the backend.
            conn.putrequest(
                self.command, self.path, skip_accept_encoding=True
            )
            for name, value in _filter_headers(self.headers.items()):
                conn.putheader(name, value)
            conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body if body else None)

            response = conn.getresponse()
            status = response.status
            resp_headers = response.getheaders()
            resp_body = response.read()
        except OSError:
            self._send_json(502, {"error": "bad gateway"})
            return
        finally:
            conn.close()

        self._relay(status, resp_headers, resp_body)

    def _relay(self, status, headers, body):
        self.send_response(status)
        for name, value in _filter_headers(headers):
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, status, obj):
        payload = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def main():
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
