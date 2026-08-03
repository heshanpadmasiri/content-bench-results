"""Dead Letter Channel consumer for RabbitMQ with an HTTP readiness endpoint.

Consumes JSON messages from the `messages` queue. Messages whose
`payload.amount` is a non-negative number are acknowledged; negative amounts,
malformed JSON, or missing/non-numeric amounts are rejected with requeue
disabled so RabbitMQ routes them through the queue's configured dead letter
exchange into `dead-letters`.
"""

import json
import logging
import numbers
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pika
import pika.exceptions

AMQP_URL = "amqp://guest:guest@127.0.0.1:53358/"
SOURCE_QUEUE = "messages"
HEALTH_PORT = 53357

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
)
log = logging.getLogger("dlc")

# Set once the consumer has successfully started consuming at least once.
_ready = threading.Event()
_shutdown = threading.Event()


def _should_ack(body: bytes) -> bool:
    """Return True if the message should be acknowledged, False if rejected."""
    try:
        message = json.loads(body)
    except (ValueError, TypeError):
        log.warning("Rejecting malformed JSON message")
        return False

    if not isinstance(message, dict):
        log.warning("Rejecting message: not a JSON object")
        return False

    payload = message.get("payload")
    if not isinstance(payload, dict):
        log.warning("Rejecting message: missing/invalid payload")
        return False

    amount = payload.get("amount")
    # bool is a subclass of int; treat it as invalid to be safe.
    if isinstance(amount, bool) or not isinstance(amount, numbers.Number):
        log.warning("Rejecting message: payload.amount is not numeric")
        return False

    if amount < 0:
        log.info("Rejecting message: negative amount %s", amount)
        return False

    return True


def _on_message(channel, method, _properties, body):
    if _should_ack(body):
        channel.basic_ack(delivery_tag=method.delivery_tag)
    else:
        # requeue=False -> routed via the dead letter exchange to `dead-letters`.
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def _consume_forever():
    """Run the consumer, reconnecting on failure until shutdown is requested."""
    parameters = pika.URLParameters(AMQP_URL)
    parameters.heartbeat = 30
    parameters.blocked_connection_timeout = 60

    while not _shutdown.is_set():
        try:
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            # Do NOT redeclare the queue; it already exists with a DLX configured.
            channel.basic_qos(prefetch_count=50)
            channel.basic_consume(
                queue=SOURCE_QUEUE,
                on_message_callback=_on_message,
                auto_ack=False,
            )
            log.info("Consuming from %r", SOURCE_QUEUE)
            _ready.set()

            # Pump events cooperatively so we can honor shutdown promptly.
            while not _shutdown.is_set():
                connection.process_data_events(time_limit=1)

            try:
                channel.stop_consuming()
                connection.close()
            except Exception:  # pragma: no cover - best effort cleanup
                pass
            return
        except pika.exceptions.AMQPError as exc:
            if _shutdown.is_set():
                return
            log.warning("AMQP connection issue (%s); retrying in 2s", exc)
            time.sleep(2)
        except Exception as exc:  # pragma: no cover - defensive
            if _shutdown.is_set():
                return
            log.warning("Unexpected consumer error (%s); retrying in 2s", exc)
            time.sleep(2)


class _HealthHandler(BaseHTTPRequestHandler):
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

    def log_message(self, *_args):  # silence default request logging
        pass


def main():
    consumer_thread = threading.Thread(
        target=_consume_forever, name="rabbitmq-consumer", daemon=True
    )
    consumer_thread.start()

    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), _HealthHandler)
    log.info("Health server listening on port %d", HEALTH_PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown.set()
        server.shutdown()
        consumer_thread.join(timeout=5)


if __name__ == "__main__":
    main()
