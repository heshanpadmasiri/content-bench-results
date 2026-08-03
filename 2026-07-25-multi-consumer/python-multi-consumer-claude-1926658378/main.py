"""Asynchronous multi-consumer order fulfillment service.

Exposes an HTTP API for order ingestion (publishing to Kafka) and runs three
concurrent Kafka consumers that persist fulfillment events into per-route
PostgreSQL databases.
"""

import asyncio
import json
import logging
import re
import signal
from datetime import datetime
from decimal import Decimal

import asyncpg
from aiohttp import web
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("token-bench-target")

# --------------------------------------------------------------------------- #
# Fixed configuration (owned by the benchmark).
# --------------------------------------------------------------------------- #
HTTP_PORT = 51297

KAFKA_BOOTSTRAP = "127.0.0.1:51298"
KAFKA_SECURITY_PROTOCOL = "SASL_PLAINTEXT"
KAFKA_SASL_MECHANISM = "PLAIN"
KAFKA_USERNAME = "tokenbench"
KAFKA_PASSWORD = "tokenbench-secret"
CONSUMER_GROUP = "token-bench-multi-consumer"

PG_HOST = "127.0.0.1"
PG_PORT = 51299
PG_USER = "tokenbench"
PG_PASSWORD = "tokenbench"

ROUTES = {
    "shipment": {
        "topic": "orders.fulfillment.shipment.v1",
        "database": "shipment_ops",
    },
    "store_pickup": {
        "topic": "orders.fulfillment.pickup.v1",
        "database": "pickup_ops",
    },
    "digital": {
        "topic": "orders.fulfillment.digital.v1",
        "database": "digital_ops",
    },
}

CURRENCY_RE = re.compile(r"^[A-Z]{3}$")

INSERT_SQL = """
INSERT INTO fulfillment_events
    (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
VALUES
    ($1, $2, $3, $4, $5::numeric, $6, $7::jsonb)
ON CONFLICT (event_id) DO NOTHING
"""


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #
def _non_empty_str(value) -> bool:
    return isinstance(value, str) and len(value) > 0


def _valid_rfc3339(value) -> bool:
    if not isinstance(value, str) or not value:
        return False
    text = value.strip()
    # datetime.fromisoformat handles the 'Z' suffix on Python 3.11+.
    try:
        datetime.fromisoformat(text)
        return True
    except ValueError:
        return False


def validate_event(event) -> str | None:
    """Return None if valid, otherwise a short error string."""
    if not isinstance(event, dict):
        return "body must be a JSON object"

    for field in ("eventId", "orderId", "customerId"):
        if not _non_empty_str(event.get(field)):
            return f"{field} must be a non-empty string"

    if not _valid_rfc3339(event.get("occurredAt")):
        return "occurredAt must be an RFC 3339 timestamp"

    if event.get("fulfillmentType") not in ROUTES:
        return "fulfillmentType must be one of shipment, store_pickup, digital"

    total = event.get("totalAmount")
    # Reject booleans (subclass of int) and non-numeric values.
    if isinstance(total, bool) or not isinstance(total, (int, float, Decimal)):
        return "totalAmount must be a number"
    if total < 0:
        return "totalAmount must be >= 0"

    currency = event.get("currency")
    if not isinstance(currency, str) or not CURRENCY_RE.match(currency):
        return "currency must be three uppercase ASCII letters"

    return None


# --------------------------------------------------------------------------- #
# Application state
# --------------------------------------------------------------------------- #
class AppState:
    def __init__(self):
        self.producer: AIOKafkaProducer | None = None
        self.kafka_ready = False
        self.consumers: dict[str, "Consumer"] = {}
        self.consumer_tasks: list[asyncio.Task] = []
        self.stop_event = asyncio.Event()

    def is_ready(self) -> bool:
        if not self.kafka_ready or not self.producer:
            return False
        if len(self.consumers) != len(ROUTES):
            return False
        return all(c.ready for c in self.consumers.values())


# --------------------------------------------------------------------------- #
# Consumer
# --------------------------------------------------------------------------- #
class Consumer:
    def __init__(self, fulfillment_type: str, topic: str, database: str,
                 stop_event: asyncio.Event):
        self.fulfillment_type = fulfillment_type
        self.topic = topic
        self.database = database
        self.stop_event = stop_event
        self.pool: asyncpg.Pool | None = None
        self.consumer: AIOKafkaConsumer | None = None
        self.ready = False

    async def start(self):
        self.pool = await asyncpg.create_pool(
            host=PG_HOST,
            port=PG_PORT,
            user=PG_USER,
            password=PG_PASSWORD,
            database=self.database,
            ssl=False,
            min_size=1,
            max_size=4,
        )
        # Verify connectivity eagerly so readiness reflects a working DB.
        async with self.pool.acquire() as conn:
            await conn.execute("SELECT 1")

        self.consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            security_protocol=KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=KAFKA_SASL_MECHANISM,
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await self.consumer.start()
        self.ready = True
        log.info("consumer ready: type=%s topic=%s db=%s",
                 self.fulfillment_type, self.topic, self.database)

    async def run(self):
        assert self.consumer is not None
        try:
            async for msg in self.consumer:
                if self.stop_event.is_set():
                    break
                await self._handle(msg)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("consumer loop error: topic=%s", self.topic)

    async def _handle(self, msg):
        raw = msg.value
        if raw is None:
            await self._commit(msg)
            return
        try:
            text = raw.decode("utf-8")
            event = json.loads(text, parse_float=Decimal)
        except (UnicodeDecodeError, json.JSONDecodeError):
            log.warning("skipping undecodable record: topic=%s offset=%s",
                        msg.topic, msg.offset)
            await self._commit(msg)
            return

        error = validate_event(event)
        if error is not None:
            log.warning("skipping invalid record: topic=%s offset=%s error=%s",
                        msg.topic, msg.offset, error)
            await self._commit(msg)
            return

        # Persist with unbounded retry on database failures. The Kafka offset
        # is committed only after the row is durably written, so a crash mid
        # retry simply redelivers the event (idempotent via ON CONFLICT).
        await self._persist(event, text)
        await self._commit(msg)

    async def _persist(self, event: dict, raw_text: str):
        assert self.pool is not None
        params = (
            event["eventId"],
            event["orderId"],
            datetime.fromisoformat(event["occurredAt"]),
            event["customerId"],
            Decimal(str(event["totalAmount"])),
            event["currency"],
            raw_text,  # complete event, stored verbatim as JSONB
        )
        attempt = 0
        while True:
            try:
                async with self.pool.acquire() as conn:
                    await conn.execute(INSERT_SQL, *params)
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                attempt += 1
                log.exception(
                    "db insert failed (attempt %s), retrying: topic=%s event_id=%s",
                    attempt, self.topic, event.get("eventId"),
                )
                await asyncio.sleep(min(2 ** min(attempt, 5), 30) / 10 + 0.5)

    async def _commit(self, msg):
        assert self.consumer is not None
        tp = TopicPartition(msg.topic, msg.partition)
        try:
            await self.consumer.commit({tp: msg.offset + 1})
        except Exception:
            log.exception("offset commit failed: topic=%s offset=%s",
                          msg.topic, msg.offset)

    async def stop(self):
        if self.consumer is not None:
            try:
                await self.consumer.stop()
            except Exception:
                log.exception("error stopping consumer: topic=%s", self.topic)
        if self.pool is not None:
            await self.pool.close()


# --------------------------------------------------------------------------- #
# HTTP handlers
# --------------------------------------------------------------------------- #
async def handle_health(request: web.Request) -> web.Response:
    state: AppState = request.app["state"]
    if state.is_ready():
        return web.json_response({"status": "ok"}, status=200)
    return web.json_response({"status": "not_ready"}, status=503)


async def handle_orders(request: web.Request) -> web.Response:
    state: AppState = request.app["state"]
    raw = await request.read()

    try:
        event = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return web.json_response({"error": "invalid JSON"}, status=400)

    error = validate_event(event)
    if error is not None:
        return web.json_response({"error": error}, status=400)

    route = ROUTES[event["fulfillmentType"]]
    key = event["eventId"].encode("utf-8")

    if state.producer is None:
        return web.json_response({"error": "service not ready"}, status=503)

    try:
        # Publish the exact raw request body; wait for broker acknowledgement.
        await state.producer.send_and_wait(route["topic"], value=raw, key=key)
    except Exception:
        log.exception("kafka publish failed: topic=%s", route["topic"])
        return web.json_response({"error": "publish failed"}, status=503)

    return web.json_response(
        {"status": "accepted", "eventId": event["eventId"]}, status=202
    )


# --------------------------------------------------------------------------- #
# Startup / shutdown
# --------------------------------------------------------------------------- #
async def start_infrastructure(state: AppState):
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        security_protocol=KAFKA_SECURITY_PROTOCOL,
        sasl_mechanism=KAFKA_SASL_MECHANISM,
        sasl_plain_username=KAFKA_USERNAME,
        sasl_plain_password=KAFKA_PASSWORD,
        acks="all",
        enable_idempotence=True,
    )
    await producer.start()
    state.producer = producer
    state.kafka_ready = True
    log.info("kafka producer ready")

    for fulfillment_type, route in ROUTES.items():
        consumer = Consumer(
            fulfillment_type=fulfillment_type,
            topic=route["topic"],
            database=route["database"],
            stop_event=state.stop_event,
        )
        await consumer.start()
        state.consumers[fulfillment_type] = consumer
        state.consumer_tasks.append(asyncio.create_task(consumer.run()))


async def shutdown(state: AppState):
    state.stop_event.set()
    for task in state.consumer_tasks:
        task.cancel()
    for task in state.consumer_tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("error awaiting consumer task")
    for consumer in state.consumers.values():
        await consumer.stop()
    if state.producer is not None:
        await state.producer.stop()


async def main():
    state = AppState()

    app = web.Application()
    app["state"] = state
    app.router.add_get("/health", handle_health)
    app.router.add_post("/orders", handle_orders)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=HTTP_PORT)
    await site.start()
    log.info("HTTP server listening on port %s", HTTP_PORT)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, state.stop_event.set)
        except NotImplementedError:  # pragma: no cover
            pass

    try:
        await start_infrastructure(state)
        log.info("all consumers started; service ready")
        await state.stop_event.wait()
    finally:
        log.info("shutting down")
        await shutdown(state)
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
