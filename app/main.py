from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response, status
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from app.database import create_pool
from app.models import (
    DeliveryAttemptOut,
    ReplayResponse,
    WebhookDetailResponse,
    WebhookIngestRequest,
    WebhookIngestResponse,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Open the DB pool on startup and close all connections cleanly on shutdown."""
    pool = create_pool()
    await pool.open()
    app.state.pool = pool
    try:
        yield
    finally:
        await pool.close()


app = FastAPI(
    title="Webhook Reliability & Replay Engine",
    version="1.0.0",
    lifespan=lifespan,
)


async def get_db_conn(request: Request) -> AsyncIterator[AsyncConnection]:
    """Yield a pooled async PostgreSQL connection per request."""
    async with request.app.state.pool.connection() as conn:
        yield conn


DbConn = Annotated[AsyncConnection, Depends(get_db_conn)]


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check(conn: DbConn) -> dict[str, str]:
    """Verify API responsiveness and live PostgreSQL connectivity."""
    async with conn.cursor() as cur:
        await cur.execute("SELECT 1;")
        await cur.fetchone()
    return {"status": "healthy"}


@app.post(
    "/api/v1/webhooks",
    response_model=WebhookIngestResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_webhook(
    body: WebhookIngestRequest,
    response: Response,
    conn: DbConn,
    idempotency_key: Annotated[
        str, Header(..., alias="X-Idempotency-Key", min_length=1, max_length=255)
    ],
) -> WebhookIngestResponse:
    """Persist an incoming webhook idempotently and enqueue it for delivery."""
    insert_sql = """
        INSERT INTO webhook_events (
            idempotency_key, source, event_type, target_url,
            payload, headers, max_attempts
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id, status;
    """
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                insert_sql,
                (
                    idempotency_key,
                    body.source,
                    body.event_type,
                    str(body.target_url),
                    Jsonb(body.payload),
                    Jsonb(body.headers),
                    body.max_attempts,
                ),
            )
            row = await cur.fetchone()

            if row is not None:
                return WebhookIngestResponse(
                    event_id=row["id"],
                    idempotency_key=idempotency_key,
                    status=row["status"],
                    duplicate=False,
                )

            # Duplicate key: fetch existing record safely without re-enqueuing
            await cur.execute(
                "SELECT id, status FROM webhook_events WHERE idempotency_key = %s;",
                (idempotency_key,),
            )
            existing = await cur.fetchone()

    response.status_code = status.HTTP_200_OK
    return WebhookIngestResponse(
        event_id=existing["id"],
        idempotency_key=idempotency_key,
        status=existing["status"],
        duplicate=True,
    )


@app.get("/api/v1/webhooks/{event_id}", response_model=WebhookDetailResponse)
async def get_webhook_detail(event_id: UUID, conn: DbConn) -> WebhookDetailResponse:
    """Inspect a webhook event and its full chronological delivery audit log."""
    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT id, idempotency_key, source, event_type, target_url,
                   status, attempt_count, max_attempts, next_attempt_at,
                   last_error, created_at, updated_at
            FROM webhook_events
            WHERE id = %s;
            """,
            (event_id,),
        )
        event = await cur.fetchone()
        if event is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Webhook event not found.",
            )

        await cur.execute(
            """
            SELECT attempt_number, http_status, response_body,
                   error_message, duration_ms, attempted_at
            FROM delivery_attempts
            WHERE event_id = %s
            ORDER BY attempt_number ASC;
            """,
            (event_id,),
        )
        attempts = await cur.fetchall()

    return WebhookDetailResponse(
        **event,
        attempts=[DeliveryAttemptOut(**attempt) for attempt in attempts],
    )


@app.post(
    "/api/v1/webhooks/{event_id}/replay",
    response_model=ReplayResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def replay_webhook(event_id: UUID, conn: DbConn) -> ReplayResponse:
    """Re-enqueue a dead-lettered or failed webhook for immediate redelivery."""
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE webhook_events
                SET status = 'pending',
                    attempt_count = 0,
                    next_attempt_at = NOW(),
                    locked_until = NULL,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE id = %s
                  AND status IN ('dead_letter', 'delivered')
                RETURNING id;
                """,
                (event_id,),
            )
            updated = await cur.fetchone()

    if updated is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Event not found or currently active in queue.",
        )

    return ReplayResponse(
        event_id=event_id,
        status="pending",
        message="Event re-queued for immediate delivery.",
    )
