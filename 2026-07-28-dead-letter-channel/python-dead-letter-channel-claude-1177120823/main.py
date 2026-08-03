"""Dead Letter Channel consumer for RabbitMQ with an HTTP readiness endpoint.

- Consumes the `messages` queue with manual acknowledgements.
- Ack messages whose numeric `payload.amount` is zero or positive.
- Reject (requeue disabled) messages with a negative amount, malformed JSON,
  or a missing/non-numeric `payload.amount`. RabbitMQ routes these through the
  queue's configured dead letter exchange into `dead-letters`.
- Exposes GET /health on port 53439, which returns 200 once the consumer is
  connected and consuming.
"""

import json
import logging
import numbers
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("dlc")

AMQP_URL = "amqp://guest:guest@127.0.0.1:53440/"
SOURCE_QUEUE = "messages"
HEALTH_PORT = 53439

# Flipped to True once the consumer is connected and actively consuming.
_ready = threading.Event()


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            if _ready.is_set():
                self.send_response(200)
                body = b'{"status":"ok"}'
            else:
                self.send_response(503)
                body = b'{"status":"starting"}'
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):  # silence default stderr access logging
        pass


def start_health_server():
    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    log.info("Health server listening on :%d", HEALTH_PORT)
    return server


def _should_ack(body: bytes) -> bool:
    """Return True to ack, False to reject (dead-letter)."""
    try:
        message = json.loads(body)
    except (ValueError, TypeError):
        return False
    if not isinstance(message, dict):
        return False
    payload = message.get("payload")
    if not isinstance(payload, dict):
        return False
    amount = payload.get("amount")
    # bool is a subclass of int; treat it as non-numeric for safety.
    if isinstance(amount, bool) or not isinstance(amount, numbers.Number):
        return False
    return amount >= 0


def on_message(channel, method, properties, body):
    if _should_ack(body):
        channel.basic_ack(delivery_tag=method.delivery_tag)
    else:
        # requeue=False -> routed through the configured dead letter exchange.
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def consume_forever():
    params = pika.URLParameters(AMQP_URL)
    params.heartbeat = 30
    params.blocked_connection_timeout = 60
    while True:
        try:
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            # Do not redeclare the queue; it already exists with a DLX.
            channel.basic_qos(prefetch_count=50)
            channel.basic_consume(
                queue=SOURCE_QUEUE,
                on_message_callback=on_message,
                auto_ack=False,
            )
            log.info("Consuming from %r", SOURCE_QUEUE)
            _ready.set()
            channel.start_consuming()
        except pika.exceptions.AMQPError as exc:
            _ready.clear()
            log.warning("AMQP error, reconnecting in 2s: %s", exc)
            time.sleep(2)
        except Exception as exc:  # noqa: BLE001 - keep the consumer alive
            _ready.clear()
            log.warning("Unexpected consumer error, reconnecting in 2s: %s", exc)
            time.sleep(2)


def main():
    start_health_server()
    consume_forever()


if __name__ == "__main__":
    main()
