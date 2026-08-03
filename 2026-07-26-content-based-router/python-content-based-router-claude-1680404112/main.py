"""Content-Based Router.

Exposes:
  - GET  /health   on port 57697
  - POST /messages on port 57697

Routes POST /messages to a backend origin based on the JSON `messageType`
field, preserving method, path, query, raw body, and end-to-end headers.
"""

from __future__ import annotations

import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from jsonschema import Draft202012Validator

PORT = 57697

BACKENDS = {
    "order": "http://127.0.0.1:57698",
    "invoice": "http://127.0.0.1:57699",
}

MESSAGE_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["messageType"],
    "properties": {
        "messageType": {
            "type": "string",
            "enum": ["order", "invoice"],
        }
    },
    "additionalProperties": True,
}

_VALIDATOR = Draft202012Validator(MESSAGE_SCHEMA)

# Hop-by-hop headers (RFC 7230 6.1) must not be forwarded end-to-end.
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}


def _connection_tokens(headers) -> set[str]:
    """Header names named by any `Connection` header are hop-by-hop.

    RFC 7230 6.1: the Connection header lists connection-specific header
    field names that must not be forwarded by a proxy.
    """
    tokens = set()
    for value in headers.get_all("Connection", []):
        for token in value.split(","):
            token = token.strip().lower()
            if token:
                tokens.add(token)
    return tokens


def _is_forwardable_request_header(name: str, conn_tokens: set[str]) -> bool:
    lname = name.lower()
    if lname in HOP_BY_HOP:
        return False
    if lname in conn_tokens:
        return False
    if lname in ("host", "content-length"):
        return False
    return True


def _is_forwardable_response_header(name: str, conn_tokens: set[str]) -> bool:
    lname = name.lower()
    if lname in HOP_BY_HOP:
        return False
    if lname in conn_tokens:
        return False
    # Let the server framework manage the response framing itself.
    if lname in ("content-length", "transfer-encoding"):
        return False
    return True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # noqa: D401 - silence default logging
        pass

    # -- helpers ---------------------------------------------------------

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> bytes:
        length = self.headers.get("Content-Length")
        if length is None:
            return b""
        try:
            n = int(length)
        except (TypeError, ValueError):
            return b""
        if n <= 0:
            return b""
        return self.rfile.read(n)

    # -- routing ---------------------------------------------------------

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/health":
            self._send_json(200, {"status": "ok"})
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        if path != "/messages":
            # Consume body to keep connection sane.
            self._read_body()
            self._send_json(404, {"error": "not found"})
            return

        raw_body = self._read_body()

        # Validate JSON + schema before contacting a backend.
        try:
            parsed = json.loads(raw_body)
        except (ValueError, UnicodeDecodeError):
            self._send_json(400, {"error": "invalid JSON"})
            return

        errors = list(_VALIDATOR.iter_errors(parsed))
        if errors:
            self._send_json(400, {"error": "schema validation failed"})
            return

        origin = BACKENDS[parsed["messageType"]]
        self._proxy(origin, raw_body)

    # -- proxy -----------------------------------------------------------

    def _proxy(self, origin: str, raw_body: bytes) -> None:
        parts = urlsplit(origin)

        # http.client gives us full control over the exact bytes sent: no
        # framework-injected headers (e.g. urllib forces `Connection: close`).
        conn = http.client.HTTPConnection(
            parts.hostname, parts.port or 80, timeout=30
        )
        try:
            # skip_host / skip_accept_encoding stop http.client from adding
            # its own Host and Accept-Encoding headers.
            conn.putrequest(
                "POST",
                self.path,  # already includes the query string
                skip_host=True,
                skip_accept_encoding=True,
            )
            # Set Host for the new origin rather than forwarding the client's.
            host = parts.hostname
            if parts.port:
                host = f"{host}:{parts.port}"
            conn.putheader("Host", host)
            # Forward end-to-end request headers, preserving duplicates.
            conn_tokens = _connection_tokens(self.headers)
            for name, value in self.headers.items():
                if _is_forwardable_request_header(name, conn_tokens):
                    conn.putheader(name, value)
            conn.putheader("Content-Length", str(len(raw_body)))
            conn.endheaders(raw_body)

            resp = conn.getresponse()
            status = resp.status
            resp_headers = resp.getheaders()
            resp_conn_tokens = _connection_tokens(resp.headers)
            resp_body = resp.read()
        except OSError as e:
            self._send_json(502, {"error": f"backend unreachable: {e}"})
            return
        finally:
            conn.close()

        self.send_response(status)
        for name, value in resp_headers:
            if _is_forwardable_response_header(name, resp_conn_tokens):
                self.send_header(name, value)
        self.send_header("Content-Length", str(len(resp_body)))
        self.end_headers()
        self.wfile.write(resp_body)


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"Content-Based Router listening on port {PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
