"""Dead Letter Channel consumer for RabbitMQ with an HTTP readiness endpoint.

The application:
  * Starts a blocking RabbitMQ consumer on the ``messages`` queue.
  * Acknowledges deliveries whose ``payload.amount`` is zero or positive.
  * Rejects (nack, requeue disabled) negative amounts and malformed messages so
    that RabbitMQ routes them through the queue's configured dead letter
    exchange into ``dead-letters``.
  * Exposes ``GET /health`` on port 53507 that returns 200 once the consumer is
    connected and actively consuming.
"""

import json
import logging
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pika

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("dead-letter-consumer")

AMQP_URL = "amqp://guest:guest@127.0.0.1:53508/"
SOURCE_QUEUE = "messages"
HEALTH_PORT = 53507

# Set once the consumer is connected and ready to process deliveries.
_ready = threading.Event()


class HealthHandler(BaseHTTPRequestHandler):
    """Minimal readiness endpoint."""

    def do_GET(self):  # noqa: N802 (http.server API)
        if self.path == "/health" and _ready.is_set():
            body = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            body = b'{"status":"unavailable"}'
            self.send_response(503 if self.path == "/health" else 404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, *args):  # silence default request logging
        return


def start_health_server():
    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info("Health server listening on port %d", HEALTH_PORT)
    return server


def should_ack(body: bytes) -> bool:
    """Return True to acknowledge, False to dead-letter the delivery."""
    try:
        message = json.loads(body)
    except (ValueError, TypeError):
        logger.warning("Malformed JSON, dead-lettering")
        return False

    if not isinstance(message, dict):
        logger.warning("Message is not a JSON object, dead-lettering")
        return False

    payload = message.get("payload")
    if not isinstance(payload, dict):
        logger.warning("Missing/invalid payload, dead-lettering")
        return False

    amount = payload.get("amount")
    # bool is a subclass of int; reject it as non-numeric to be safe.
    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        logger.warning("Missing/non-numeric amount, dead-lettering")
        return False

    return amount >= 0


def on_message(channel, method, properties, body):
    if should_ack(body):
        channel.basic_ack(delivery_tag=method.delivery_tag)
    else:
        # requeue=False -> routed through the dead letter exchange.
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def consume_forever(stop_event: threading.Event):
    """Connect and consume, reconnecting until asked to stop."""
    params = pika.URLParameters(AMQP_URL)

    while not stop_event.is_set():
        try:
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            # Do NOT declare the queue; it is owned by the benchmark.
            channel.basic_qos(prefetch_count=50)
            channel.basic_consume(
                queue=SOURCE_QUEUE,
                on_message_callback=on_message,
                auto_ack=False,
            )
            logger.info("Consuming from %r", SOURCE_QUEUE)
            _ready.set()

            # Drive the I/O loop so we can react to stop_event promptly.
            while not stop_event.is_set():
                connection.process_data_events(time_limit=1.0)

            channel.stop_consuming()
            connection.close()
            return
        except pika.exceptions.AMQPError as exc:
            _ready.clear()
            logger.warning("AMQP error (%s); retrying in 2s", exc)
            time.sleep(2.0)
        except Exception as exc:  # noqa: BLE001
            _ready.clear()
            logger.warning("Unexpected error (%s); retrying in 2s", exc)
            time.sleep(2.0)


def main():
    stop_event = threading.Event()

    def handle_signal(signum, frame):
        logger.info("Received signal %d, shutting down", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    start_health_server()

    consumer_thread = threading.Thread(
        target=consume_forever, args=(stop_event,), daemon=True
    )
    consumer_thread.start()

    while not stop_event.is_set():
        time.sleep(0.5)

    consumer_thread.join(timeout=10.0)
    logger.info("Stopped")
    sys.exit(0)


if __name__ == "__main__":
    main()
