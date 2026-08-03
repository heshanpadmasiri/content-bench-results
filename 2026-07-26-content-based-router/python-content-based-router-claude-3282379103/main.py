"""Content-Based Router.

Exposes GET /health and POST /messages on port 57831. Routes messages to
backend origins based on the "messageType" field of the JSON body.
"""

import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 57831

# Backend origins as (host, port). Only the origin is fixed; the incoming path
# and query are appended per request.
BACKENDS = {
    "order": ("127.0.0.1", 57832),
    "invoice": ("127.0.0.1", 57833),
}

# Hop-by-hop headers must not be forwarded (RFC 7230 section 6.1). These plus
# Host and Content-Length are stripped when proxying in either direction.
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

STRIP_REQUEST = HOP_BY_HOP | {"host", "content-length"}
STRIP_RESPONSE = HOP_BY_HOP | {"content-length"}


def connection_nominated(headers_getter):
    """Header names listed in any Connection header (extra hop-by-hop)."""
    names = set()
    for value in headers_getter("Connection", ""), headers_getter("Proxy-Connection", ""):
        for token in value.split(","):
            token = token.strip().lower()
            if token and token not in ("close", "keep-alive"):
                names.add(token)
    return names


def validate(body):
    """Return the parsed object if it satisfies the schema, else None."""
    try:
        data = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    message_type = data.get("messageType")
    if message_type not in ("order", "invoice"):
        return None
    return data


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # noqa: D102 - silence default logging
        pass

    def _send_error(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        if self.path == "/health" or self.path.startswith("/health?"):
            payload = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        self._send_error(404)

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path != "/messages":
            self._send_error(404)
            return

        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        data = validate(body)
        if data is None:
            self._send_error(400)
            return

        host, port = BACKENDS[data["messageType"]]

        strip_req = STRIP_REQUEST | connection_nominated(self.headers.get)
        fwd_headers = [
            (key, value)
            for key, value in self.headers.items()
            if key.lower() not in strip_req
        ]

        conn = http.client.HTTPConnection(host, port, timeout=30)
        try:
            # skip_host / skip_accept_encoding stop http.client from injecting
            # its own Host and Accept-Encoding headers; we send only the
            # forwarded end-to-end headers plus a target Host and the recomputed
            # Content-Length. No Connection header is sent to the backend.
            conn.putrequest(
                "POST", self.path, skip_host=True, skip_accept_encoding=True
            )
            conn.putheader("Host", host if port == 80 else f"{host}:{port}")
            for key, value in fwd_headers:
                conn.putheader(key, value)
            conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body)

            resp = conn.getresponse()
            status = resp.status
            resp_headers = resp.getheaders()
            resp_body = resp.read()
            get_header = resp.getheader
        except OSError:
            self._send_error(502)
            return
        finally:
            conn.close()

        strip_resp = STRIP_RESPONSE | connection_nominated(get_header)
        # Use send_response_only so BaseHTTPRequestHandler does not inject its
        # own Server/Date headers; the backend's end-to-end headers are relayed
        # exactly, and Content-Length is recomputed from the buffered body.
        self.send_response_only(status)
        for key, value in resp_headers:
            if key.lower() in strip_resp:
                continue
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(resp_body)))
        self.end_headers()
        self.wfile.write(resp_body)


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
