"""Claim Check pattern implemented as two concurrent HTTP services.

Service A (port 55376) strips the user identity out of an incoming message,
stores it in Redis behind an opaque claim id, and forwards the remaining
payload to an intermediary. Service B (port 55377) receives the intermediary's
enriched payload, restores the user identity from Redis, and forwards the
result to a final delivery endpoint.
"""

import asyncio
import json
import uuid

import httpx
import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, Request, Response

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SERVICE_A_PORT = 55376
SERVICE_B_PORT = 55377

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 55378
REDIS_DB = 0

CLAIM_TTL_SECONDS = 5 * 60  # five minutes
CLAIM_KEY_PREFIX = "claim:"

INTERMEDIARY_URL = "http://127.0.0.1:55379/claimed-messages"
FINAL_URL = "http://127.0.0.1:55380/deliveries"

# ---------------------------------------------------------------------------
# Shared clients
# ---------------------------------------------------------------------------
redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB,
    decode_responses=True,
)
http_client = httpx.AsyncClient(timeout=30.0)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _is_non_empty_str(value) -> bool:
    return isinstance(value, str) and value.strip() != ""


async def _parse_json_object(request: Request):
    """Return the parsed JSON body as a dict, or None if malformed."""
    raw = await request.body()
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    return parsed


async def _relay_downstream(url: str, payload: dict) -> Response:
    """POST payload to url and translate the outcome into our response contract.

    - downstream 2xx        -> 202 with empty body
    - downstream 4xx / 5xx  -> relay exact status and body
    - downstream unreachable -> 502
    """
    try:
        resp = await http_client.post(url, json=payload)
    except httpx.RequestError:
        return Response(status_code=502)

    if 200 <= resp.status_code < 300:
        return Response(status_code=202)

    media_type = resp.headers.get("content-type")
    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type=media_type,
    )


# ---------------------------------------------------------------------------
# Service A
# ---------------------------------------------------------------------------
app_a = FastAPI()


@app_a.get("/health")
async def health_a():
    return {"status": "ok"}


@app_a.post("/messages")
async def messages_a(request: Request):
    body = await _parse_json_object(request)
    if body is None:
        return Response(status_code=400)

    # Reject payloads that already carry claim-check output fields.
    if "messageId" in body or "deliveryAddress" in body:
        return Response(status_code=400)

    if not _is_non_empty_str(body.get("userId")):
        return Response(status_code=400)
    if not _is_non_empty_str(body.get("userName")):
        return Response(status_code=400)

    address = body.get("userAddress")
    if not isinstance(address, dict):
        return Response(status_code=400)
    for field in ("street", "city", "state", "postalCode", "country"):
        if not _is_non_empty_str(address.get(field)):
            return Response(status_code=400)

    user_id = body["userId"]

    # Generate an opaque id that is not derived from / equal to the user id.
    message_id = f"message-{uuid.uuid4().hex}"

    # Store only the user id behind the claim.
    await redis_client.set(
        f"{CLAIM_KEY_PREFIX}{message_id}",
        user_id,
        ex=CLAIM_TTL_SECONDS,
    )

    # Build the forwarded payload: drop userId, add messageId, keep the rest.
    forwarded = dict(body)
    forwarded.pop("userId", None)
    forwarded["messageId"] = message_id

    return await _relay_downstream(INTERMEDIARY_URL, forwarded)


# ---------------------------------------------------------------------------
# Service B
# ---------------------------------------------------------------------------
app_b = FastAPI()


@app_b.get("/health")
async def health_b():
    return {"status": "ok"}


@app_b.post("/messages")
async def messages_b(request: Request):
    body = await _parse_json_object(request)
    if body is None:
        return Response(status_code=400)

    if "userId" in body:
        return Response(status_code=400)
    if not _is_non_empty_str(body.get("messageId")):
        return Response(status_code=400)

    message_id = body["messageId"]
    claim_key = f"{CLAIM_KEY_PREFIX}{message_id}"

    user_id = await redis_client.get(claim_key)
    if user_id is None:
        return Response(status_code=404)

    # Restore identity: drop messageId, add userId, keep the rest.
    forwarded = dict(body)
    forwarded.pop("messageId", None)
    forwarded["userId"] = user_id

    response = await _relay_downstream(FINAL_URL, forwarded)

    # Only drop the claim once delivery has genuinely succeeded (HTTP 202
    # is what _relay_downstream returns for a downstream 2xx). Retain it
    # otherwise so the message can be retried.
    if response.status_code == 202:
        await redis_client.delete(claim_key)

    return response


# ---------------------------------------------------------------------------
# Entry point: run both listeners concurrently.
# ---------------------------------------------------------------------------
async def main():
    config_a = uvicorn.Config(app_a, host="0.0.0.0", port=SERVICE_A_PORT, log_level="info")
    config_b = uvicorn.Config(app_b, host="0.0.0.0", port=SERVICE_B_PORT, log_level="info")
    server_a = uvicorn.Server(config_a)
    server_b = uvicorn.Server(config_b)

    try:
        await asyncio.gather(server_a.serve(), server_b.serve())
    finally:
        await http_client.aclose()
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
