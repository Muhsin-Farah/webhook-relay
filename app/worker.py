import asyncio
import logging
import random
import signal
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from psycopg_pool import AsyncConnectionPool

from app.config import settings
from app.database import create_pool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("webhook_worker")


def compute_backoff(attempt_number: int) -> timedelta:
    """Compute capped exponential backoff (2^n seconds) plus uniform jitter."""
    base_delay = min(2**attempt_number, 300)
    jitter = random.uniform(0, 1.0)
    return timedelta(seconds=base_delay + jitter)


async def claim_batch(pool: AsyncConnectionPool) -> list[dict[str, Any]]:
    """Atomically claim due webhooks or reclaim expired worker leases."""
    claim_sql = """
        WITH due_events AS (
            SELECT id
            FROM webhook_events
            WHERE (status = 'pending' AND next_attempt_at <= NOW())
               OR (status = 'processing' AND locked_until <= NOW())
            ORDER BY next_attempt_at ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        )
        UPDATE webhook_events AS we
        SET status = 'processing',
            locked_until = NOW() + (%s || ' seconds')::interval,
            updated_at = NOW()
        FROM due_events
        WHERE we.id = due_events.id
        RETURNING we.id, we.idempotency_key, we.source, we.event_type,
                  we.target_url, we.payload, we.headers,
                  we.attempt_count, we.max_attempts;
    """
    async with pool.connection() as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    claim_sql,
                    (settings.worker_batch_size, str(settings.worker_lease_seconds)),
                )
                return await cur.fetchall()


async def deliver_single_event(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    event: dict[str, Any],
) -> None:
    """Send one webhook HTTP POST and persist delivery outcome + audit record."""
    next_attempt_num = event["attempt_count"] + 1
    outbound_headers = {
        "Content-Type": "application/json",
        "X-Idempotency-Key": event["idempotency_key"],
        "X-Webhook-Source": event["source"],
        "X-Webhook-Event": event["event_type"],
        **event["headers"],
    }

    start_ns = time.perf_counter_ns()
    http_status: int | None = None
    response_body: str | None = None
    error_message: str | None = None
    succeeded = False

    try:
        resp = await client.post(
            event["target_url"],
            json=event["payload"],
            headers=outbound_headers,
        )
        http_status = resp.status_code
        response_body = resp.text[:1000]  # Truncate large HTML/JSON responses
        succeeded = 200 <= resp.status_code < 300
        if not succeeded:
            error_message = f"Non-2xx HTTP status: {resp.status_code}"
    except httpx.RequestError as exc:
        error_message = f"{type(exc).__name__}: {exc}"

    duration_ms = max(1, (time.perf_counter_ns() - start_ns) // 1_000_000)

    async with pool.connection() as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO delivery_attempts (
                        event_id, attempt_number, http_status,
                        response_body, error_message, duration_ms
                    )
                    VALUES (%s, %s, %s, %s, %s, %s);
                    """,
                    (
                        event["id"],
                        next_attempt_num,
                        http_status,
                        response_body,
                        error_message,
                        duration_ms,
                    ),
                )

                if succeeded:
                    await cur.execute(
                        """
                        UPDATE webhook_events
                        SET status = 'delivered',
                            attempt_count = %s,
                            locked_until = NULL,
                            last_error = NULL,
                            updated_at = NOW()
                        WHERE id = %s;
                        """,
                        (next_attempt_num, event["id"]),
                    )
                    logger.info(
                        "Delivered event %s on attempt %d",
                        event["id"],
                        next_attempt_num,
                    )
                elif next_attempt_num >= event["max_attempts"]:
                    await cur.execute(
                        """
                        UPDATE webhook_events
                        SET status = 'dead_letter',
                            attempt_count = %s,
                            locked_until = NULL,
                            last_error = %s,
                            updated_at = NOW()
                        WHERE id = %s;
                        """,
                        (next_attempt_num, error_message, event["id"]),
                    )
                    logger.warning(
                        "Event %s moved to dead_letter after %d attempts: %s",
                        event["id"],
                        next_attempt_num,
                        error_message,
                    )
                else:
                    retry_at = datetime.now(UTC) + compute_backoff(next_attempt_num)
                    await cur.execute(
                        """
                        UPDATE webhook_events
                        SET status = 'pending',
                            attempt_count = %s,
                            next_attempt_at = %s,
                            locked_until = NULL,
                            last_error = %s,
                            updated_at = NOW()
                        WHERE id = %s;
                        """,
                        (next_attempt_num, retry_at, error_message, event["id"]),
                    )
                    logger.info(
                        "Scheduled retry %d/%d for event %s at %s",
                        next_attempt_num,
                        event["max_attempts"],
                        event["id"],
                        retry_at.isoformat(),
                    )


async def run_worker() -> None:
    """Main worker loop with graceful SIGINT/SIGTERM shutdown."""
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    pool = create_pool()
    await pool.open()
    logger.info("Webhook worker started.")

    try:
        async with httpx.AsyncClient(timeout=settings.http_timeout_seconds) as client:
            while not stop_event.is_set():
                batch = await claim_batch(pool)
                if not batch:
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(),
                            timeout=settings.worker_poll_interval_sec,
                        )
                    except TimeoutError:
                        continue
                else:
                    await asyncio.gather(
                        *(deliver_single_event(pool, client, event) for event in batch)
                    )
    finally:
        await pool.close()
        logger.info("Webhook worker shut down cleanly.")


if __name__ == "__main__":
    asyncio.run(run_worker())
