"""Asynchronous multi-consumer order fulfillment service.

Exposes an HTTP API on port 51029:
  - GET  /health  -> 2xx once Kafka, all DBs, and all consumers are ready.
  - POST /orders   -> validates and publishes an order event to Kafka.

Three Kafka consumers (one per fulfillment topic) run concurrently and persist
events idempotently into their route's PostgreSQL database.
"""

import asyncio
import json
import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation

import asyncpg
from aiohttp import web
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("token-bench-target")

# --------------------------------------------------------------------------- #
# Configuration                                                               #
# --------------------------------------------------------------------------- #

HTTP_PORT = 51029

KAFKA_BOOTSTRAP = "127.0.0.1:51030"
KAFKA_SECURITY_PROTOCOL = "SASL_PLAINTEXT"
KAFKA_SASL_MECHANISM = "PLAIN"
KAFKA_USERNAME = "tokenbench"
KAFKA_PASSWORD = "tokenbench-secret"
CONSUMER_GROUP = "token-bench-multi-consumer"

VALID_FULFILLMENT_TYPES = ("shipment", "store_pickup", "digital")

# fulfillmentType -> (kafka topic, postgres url)
ROUTES = {
    "shipment": (
        "orders.fulfillment.shipment.v1",
        "postgres://tokenbench:tokenbench@127.0.0.1:51031/shipment_ops?sslmode=disable",
    ),
    "store_pickup": (
        "orders.fulfillment.pickup.v1",
        "postgres://tokenbench:tokenbench@127.0.0.1:51031/pickup_ops?sslmode=disable",
    ),
    "digital": (
        "orders.fulfillment.digital.v1",
        "postgres://tokenbench:tokenbench@127.0.0.1:51031/digital_ops?sslmode=disable",
    ),
}

DB_RETRY_BASE_DELAY = 0.5
DB_RETRY_MAX_DELAY = 10.0

INSERT_SQL = """
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
ON CONFLICT (event_id) DO NOTHING
"""


# --------------------------------------------------------------------------- #
# Validation                                                                  #
# --------------------------------------------------------------------------- #


def _is_non_empty_str(value) -> bool:
    return isinstance(value, str) and len(value) > 0


def _is_rfc3339(value) -> bool:
    if not isinstance(value, str) or not value:
        return False
    text = value
    # datetime.fromisoformat accepts 'Z' from Python 3.11+, but normalise anyway.
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        datetime.fromisoformat(text)
    except ValueError:
        return False
    return True


def _is_valid_currency(value) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 3
        and value.isascii()
        and value.isalpha()
        and value.isupper()
    )


def _is_valid_amount(value) -> bool:
    # Must be a JSON number (not bool) >= 0.
    if isinstance(value, bool):
        return False
    if not isinstance(value, (int, float)):
        return False
    return value >= 0


def validate_event(event) -> str | None:
    """Return None if valid, otherwise an error message string."""
    if not isinstance(event, dict):
        return "body must be a JSON object"
    if not _is_non_empty_str(event.get("eventId")):
        return "eventId must be a non-empty string"
    if not _is_non_empty_str(event.get("orderId")):
        return "orderId must be a non-empty string"
    if not _is_non_empty_str(event.get("customerId")):
        return "customerId must be a non-empty string"
    if not _is_rfc3339(event.get("occurredAt")):
        return "occurredAt must be an RFC 3339 timestamp"
    if event.get("fulfillmentType") not in VALID_FULFILLMENT_TYPES:
        return "fulfillmentType must be one of shipment, store_pickup, digital"
    if not _is_valid_amount(event.get("totalAmount")):
        return "totalAmount must be a number >= 0"
    if not _is_valid_currency(event.get("currency")):
        return "currency must be three uppercase ASCII letters"
    return None


def parse_occurred_at(value: str) -> datetime:
    text = value
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text)


# --------------------------------------------------------------------------- #
# Database helpers                                                            #
# --------------------------------------------------------------------------- #


def strip_dsn(url: str) -> str:
    """asyncpg does not understand libpq's sslmode query param; drop it.

    All target databases are reached over a plaintext local connection, so SSL
    is disabled regardless.
    """
    return url.split("?", 1)[0]


# --------------------------------------------------------------------------- #
# Application service                                                         #
# --------------------------------------------------------------------------- #


class Service:
    def __init__(self) -> None:
        self.producer: AIOKafkaProducer | None = None
        self.pools: dict[str, asyncpg.Pool] = {}
        self.consumers: dict[str, AIOKafkaConsumer] = {}
        self.consumer_tasks: list[asyncio.Task] = []
        self.consumers_ready: dict[str, bool] = {ft: False for ft in ROUTES}
        self.ready = False

    async def start(self) -> None:
        # 1. Kafka producer.
        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            security_protocol=KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=KAFKA_SASL_MECHANISM,
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
            acks="all",
            enable_idempotence=True,
        )
        await self.producer.start()
        log.info("Kafka producer started")

        # 2. Database pools (one per route database).
        for ft, (_topic, url) in ROUTES.items():
            pool = await asyncpg.create_pool(
                dsn=strip_dsn(url),
                ssl=False,
                min_size=1,
                max_size=5,
            )
            self.pools[ft] = pool
            log.info("Database pool ready for %s", ft)

        # 3. Consumers (one per topic), started concurrently.
        for ft, (topic, _url) in ROUTES.items():
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=CONSUMER_GROUP,
                security_protocol=KAFKA_SECURITY_PROTOCOL,
                sasl_mechanism=KAFKA_SASL_MECHANISM,
                sasl_plain_username=KAFKA_USERNAME,
                sasl_plain_password=KAFKA_PASSWORD,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            self.consumers[ft] = consumer
            log.info("Kafka consumer started for %s (%s)", ft, topic)

        for ft in ROUTES:
            task = asyncio.create_task(self._consume_loop(ft), name=f"consumer-{ft}")
            self.consumer_tasks.append(task)

        self.ready = True
        log.info("Service ready")

    async def stop(self) -> None:
        self.ready = False
        for task in self.consumer_tasks:
            task.cancel()
        for task in self.consumer_tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        for consumer in self.consumers.values():
            try:
                await consumer.stop()
            except Exception:  # noqa: BLE001
                pass
        if self.producer is not None:
            try:
                await self.producer.stop()
            except Exception:  # noqa: BLE001
                pass
        for pool in self.pools.values():
            try:
                await pool.close()
            except Exception:  # noqa: BLE001
                pass

    # ----- publishing --------------------------------------------------- #

    async def publish(self, fulfillment_type: str, key: str, raw_body: bytes) -> None:
        topic, _url = ROUTES[fulfillment_type]
        future = await self.producer.send(
            topic,
            value=raw_body,
            key=key.encode("utf-8"),
        )
        # Wait for broker acknowledgement.
        await future

    # ----- consuming ---------------------------------------------------- #

    async def _consume_loop(self, fulfillment_type: str) -> None:
        consumer = self.consumers[fulfillment_type]
        pool = self.pools[fulfillment_type]
        self.consumers_ready[fulfillment_type] = True
        try:
            async for msg in consumer:
                await self._handle_record(fulfillment_type, pool, consumer, msg)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("Consumer loop for %s crashed", fulfillment_type)

    async def _handle_record(self, fulfillment_type, pool, consumer, msg) -> None:
        # 1. Decode and validate.
        try:
            event = json.loads(msg.value)
        except (ValueError, TypeError):
            log.warning("Skipping non-JSON record on %s", fulfillment_type)
            await self._commit(consumer, msg)
            return

        error = validate_event(event)
        if error is not None:
            log.warning("Skipping invalid record on %s: %s", fulfillment_type, error)
            await self._commit(consumer, msg)
            return

        # 2 & 3. Insert idempotently, retrying DB failures forever.
        await self._insert_with_retry(pool, event, msg.value, fulfillment_type)

        # 4. Commit offset only after the DB operation succeeds.
        await self._commit(consumer, msg)

    async def _insert_with_retry(self, pool, event, raw_value, fulfillment_type) -> None:
        occurred_at = parse_occurred_at(event["occurredAt"])
        try:
            total_amount = Decimal(str(event["totalAmount"]))
        except (InvalidOperation, ValueError):
            total_amount = Decimal(0)
        # Canonical JSON payload holding the complete event.
        if isinstance(raw_value, (bytes, bytearray)):
            payload = raw_value.decode("utf-8")
        else:
            payload = json.dumps(event)

        delay = DB_RETRY_BASE_DELAY
        while True:
            try:
                async with pool.acquire() as conn:
                    await conn.execute(
                        INSERT_SQL,
                        event["eventId"],
                        event["orderId"],
                        occurred_at,
                        event["customerId"],
                        total_amount,
                        event["currency"],
                        payload,
                    )
                return
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception(
                    "DB insert failed for %s (event %s); retrying in %.1fs",
                    fulfillment_type,
                    event.get("eventId"),
                    delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, DB_RETRY_MAX_DELAY)

    async def _commit(self, consumer, msg) -> None:
        tp = TopicPartition(msg.topic, msg.partition)
        while True:
            try:
                await consumer.commit({tp: msg.offset + 1})
                return
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("Offset commit failed; retrying")
                await asyncio.sleep(0.5)


# --------------------------------------------------------------------------- #
# HTTP handlers                                                               #
# --------------------------------------------------------------------------- #


async def handle_health(request: web.Request) -> web.Response:
    service: Service = request.app["service"]
    ready = (
        service.ready
        and service.producer is not None
        and len(service.pools) == len(ROUTES)
        and all(service.consumers_ready.values())
    )
    if not ready:
        return web.json_response({"status": "starting"}, status=503)
    return web.json_response({"status": "ok"}, status=200)


async def handle_orders(request: web.Request) -> web.Response:
    service: Service = request.app["service"]

    raw_body = await request.read()

    try:
        event = json.loads(raw_body)
    except (ValueError, TypeError):
        return web.json_response({"error": "invalid JSON"}, status=400)

    error = validate_event(event)
    if error is not None:
        return web.json_response({"error": error}, status=400)

    fulfillment_type = event["fulfillmentType"]
    event_id = event["eventId"]

    try:
        await service.publish(fulfillment_type, event_id, raw_body)
    except (KafkaError, asyncio.TimeoutError, Exception) as exc:  # noqa: BLE001
        log.error("Kafka publish failed: %s", exc)
        return web.json_response({"error": "kafka unavailable"}, status=503)

    return web.json_response(
        {"status": "accepted", "eventId": event_id},
        status=202,
    )


# --------------------------------------------------------------------------- #
# Application lifecycle                                                       #
# --------------------------------------------------------------------------- #


async def on_startup(app: web.Application) -> None:
    service: Service = app["service"]
    await service.start()


async def on_cleanup(app: web.Application) -> None:
    service: Service = app["service"]
    await service.stop()


def make_app() -> web.Application:
    app = web.Application()
    app["service"] = Service()
    app.router.add_get("/health", handle_health)
    app.router.add_post("/orders", handle_orders)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


def main() -> None:
    app = make_app()
    web.run_app(app, host="0.0.0.0", port=HTTP_PORT)


if __name__ == "__main__":
    main()
