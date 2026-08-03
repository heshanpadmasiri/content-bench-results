"""Asynchronous multi-consumer order fulfillment service.

Exposes an HTTP API (POST /orders, GET /health) that validates incoming order
events and publishes them to one of three Kafka topics based on the
``fulfillmentType``. Three concurrent Kafka consumers persist every event into
the matching PostgreSQL database, idempotently keyed by ``event_id``.
"""

import asyncio
import json
import logging
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

from aiohttp import web
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
import asyncpg

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("token-bench-target")

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

HTTP_PORT = 50765

KAFKA_BOOTSTRAP = "127.0.0.1:50766"
KAFKA_SECURITY_PROTOCOL = "SASL_PLAINTEXT"
KAFKA_SASL_MECHANISM = "PLAIN"
KAFKA_SASL_USERNAME = "tokenbench"
KAFKA_SASL_PASSWORD = "tokenbench-secret"
KAFKA_GROUP = "token-bench-multi-consumer"

# fulfillmentType -> (kafka topic, postgres dsn)
ROUTES = {
    "shipment": (
        "orders.fulfillment.shipment.v1",
        "postgresql://tokenbench:tokenbench@127.0.0.1:50767/shipment_ops",
    ),
    "store_pickup": (
        "orders.fulfillment.pickup.v1",
        "postgresql://tokenbench:tokenbench@127.0.0.1:50767/pickup_ops",
    ),
    "digital": (
        "orders.fulfillment.digital.v1",
        "postgresql://tokenbench:tokenbench@127.0.0.1:50767/digital_ops",
    ),
}

CURRENCY_RE = re.compile(r"^[A-Z]{3}$")

INSERT_SQL = """
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
ON CONFLICT (event_id) DO NOTHING
"""


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #

class ValidationError(Exception):
    """Raised when an event does not satisfy the schema."""


def _parse_rfc3339(value) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValidationError("occurredAt must be an RFC 3339 string")
    text = value.strip()
    # datetime.fromisoformat (3.11+) accepts a trailing 'Z' and offsets.
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        raise ValidationError("occurredAt is not a valid RFC 3339 timestamp")
    if dt.tzinfo is None:
        raise ValidationError("occurredAt must include a timezone offset")
    return dt


def validate_event(event) -> dict:
    """Validate a decoded event object, returning normalized field values.

    Raises ``ValidationError`` on any violation.
    """
    if not isinstance(event, dict):
        raise ValidationError("body must be a JSON object")

    for field in ("eventId", "orderId", "customerId"):
        val = event.get(field)
        if not isinstance(val, str) or val == "":
            raise ValidationError(f"{field} must be a non-empty string")

    occurred_at = _parse_rfc3339(event.get("occurredAt"))

    fulfillment_type = event.get("fulfillmentType")
    if fulfillment_type not in ROUTES:
        raise ValidationError("fulfillmentType is invalid")

    total_amount = event.get("totalAmount")
    # Must be a JSON number (not a bool, not a string) and >= 0.
    if isinstance(total_amount, bool) or not isinstance(total_amount, (int, float)):
        raise ValidationError("totalAmount must be a number")
    if total_amount < 0:
        raise ValidationError("totalAmount must be >= 0")
    try:
        total_decimal = Decimal(str(total_amount))
    except (InvalidOperation, ValueError):
        raise ValidationError("totalAmount is not a valid number")

    currency = event.get("currency")
    if not isinstance(currency, str) or not CURRENCY_RE.match(currency):
        raise ValidationError("currency must be three uppercase ASCII letters")

    return {
        "event_id": event["eventId"],
        "order_id": event["orderId"],
        "occurred_at": occurred_at,
        "customer_id": event["customerId"],
        "total_amount": total_decimal,
        "currency": currency,
        "fulfillment_type": fulfillment_type,
    }


# --------------------------------------------------------------------------- #
# Application state
# --------------------------------------------------------------------------- #

class Service:
    def __init__(self):
        self.producer: AIOKafkaProducer | None = None
        self.pools: dict[str, asyncpg.Pool] = {}
        self.consumers: dict[str, AIOKafkaConsumer] = {}
        self.consumer_tasks: list[asyncio.Task] = []
        self._stopping = asyncio.Event()

    @property
    def ready(self) -> bool:
        return (
            self.producer is not None
            and len(self.pools) == len(ROUTES)
            and len(self.consumers) == len(ROUTES)
            and len(self.consumer_tasks) == len(ROUTES)
            and all(not t.done() for t in self.consumer_tasks)
        )

    # ---- lifecycle ----------------------------------------------------- #

    async def start(self):
        # Kafka producer (acks="all" so we wait for a durable ack).
        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            security_protocol=KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=KAFKA_SASL_MECHANISM,
            sasl_plain_username=KAFKA_SASL_USERNAME,
            sasl_plain_password=KAFKA_SASL_PASSWORD,
            acks="all",
            enable_idempotence=True,
        )
        await self.producer.start()
        log.info("kafka producer started")

        # PostgreSQL pools, one per route.
        for ftype, (_topic, dsn) in ROUTES.items():
            self.pools[ftype] = await asyncpg.create_pool(
                dsn=dsn, min_size=1, max_size=5
            )
            log.info("postgres pool ready for %s", ftype)

        # Consumers, one per topic.
        for ftype, (topic, _dsn) in ROUTES.items():
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                security_protocol=KAFKA_SECURITY_PROTOCOL,
                sasl_mechanism=KAFKA_SASL_MECHANISM,
                sasl_plain_username=KAFKA_SASL_USERNAME,
                sasl_plain_password=KAFKA_SASL_PASSWORD,
                group_id=KAFKA_GROUP,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            self.consumers[ftype] = consumer
            log.info("kafka consumer started for %s (%s)", ftype, topic)

        for ftype in ROUTES:
            task = asyncio.create_task(
                self._consume_loop(ftype), name=f"consume-{ftype}"
            )
            self.consumer_tasks.append(task)

        log.info("service ready")

    async def stop(self):
        self._stopping.set()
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

    # ---- publishing ---------------------------------------------------- #

    async def publish(self, ftype: str, raw_body: bytes, event_id: str):
        topic, _dsn = ROUTES[ftype]
        await self.producer.send_and_wait(
            topic, value=raw_body, key=event_id.encode("utf-8")
        )

    # ---- consuming ----------------------------------------------------- #

    async def _consume_loop(self, ftype: str):
        consumer = self.consumers[ftype]
        pool = self.pools[ftype]
        async for msg in consumer:
            try:
                fields = self._decode_and_validate(msg.value)
            except ValidationError as exc:
                # Malformed/invalid record: skip it but advance the offset so we
                # don't get stuck reprocessing a poison message forever.
                log.warning("dropping invalid record on %s: %s", ftype, exc)
                await consumer.commit()
                continue

            # Persist with retry; only commit the offset once the DB succeeds.
            await self._persist_with_retry(pool, fields, ftype)
            await consumer.commit()

    def _decode_and_validate(self, value: bytes) -> dict:
        if value is None:
            raise ValidationError("empty record")
        try:
            event = json.loads(value)
        except (ValueError, TypeError):
            raise ValidationError("record is not valid JSON")
        fields = validate_event(event)
        # Store the full, original event in the payload column.
        fields["payload"] = json.dumps(event)
        return fields

    async def _persist_with_retry(self, pool, fields, ftype):
        delay = 0.5
        while not self._stopping.is_set():
            try:
                async with pool.acquire() as conn:
                    await conn.execute(
                        INSERT_SQL,
                        fields["event_id"],
                        fields["order_id"],
                        fields["occurred_at"],
                        fields["customer_id"],
                        fields["total_amount"],
                        fields["currency"],
                        fields["payload"],
                    )
                return
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "db insert failed for %s (event %s), retrying: %s",
                    ftype,
                    fields.get("event_id"),
                    exc,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)


# --------------------------------------------------------------------------- #
# HTTP handlers
# --------------------------------------------------------------------------- #

def json_response(payload: dict, status: int) -> web.Response:
    return web.Response(
        body=json.dumps(payload).encode("utf-8"),
        status=status,
        content_type="application/json",
    )


async def handle_health(request: web.Request) -> web.Response:
    service: Service = request.app["service"]
    if service.ready:
        return json_response({"status": "ok"}, 200)
    return json_response({"status": "starting"}, 503)


async def handle_orders(request: web.Request) -> web.Response:
    service: Service = request.app["service"]

    raw_body = await request.read()
    try:
        event = json.loads(raw_body)
    except (ValueError, TypeError):
        return json_response({"error": "invalid JSON"}, 400)

    try:
        fields = validate_event(event)
    except ValidationError as exc:
        return json_response({"error": str(exc)}, 400)

    ftype = fields["fulfillment_type"]
    event_id = fields["event_id"]

    try:
        # Publish the exact raw request body; wait for the ack.
        await service.publish(ftype, raw_body, event_id)
    except KafkaError as exc:
        log.error("kafka publish failed: %s", exc)
        return json_response({"error": "kafka unavailable"}, 503)
    except Exception as exc:  # noqa: BLE001
        log.error("kafka publish failed: %s", exc)
        return json_response({"error": "kafka unavailable"}, 503)

    return json_response({"status": "accepted", "eventId": event_id}, 202)


# --------------------------------------------------------------------------- #
# Bootstrap
# --------------------------------------------------------------------------- #

async def main():
    service = Service()

    app = web.Application()
    app["service"] = service
    app.router.add_get("/health", handle_health)
    app.router.add_post("/orders", handle_orders)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=HTTP_PORT)
    await site.start()
    log.info("http server listening on :%d", HTTP_PORT)

    # Start Kafka/DB/consumers concurrently with the HTTP server already up so
    # /health can report readiness truthfully during startup.
    await service.start()

    stop_event = asyncio.Event()
    try:
        await stop_event.wait()
    finally:
        await service.stop()
        await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
