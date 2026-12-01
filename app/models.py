from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, HttpUrl


class WebhookIngestRequest(BaseModel):
    source: str = Field(..., min_length=1, max_length=100, examples=["stripe"])
    event_type: str = Field(
        ..., min_length=1, max_length=100, examples=["payment.succeeded"]
    )
    target_url: HttpUrl
    payload: dict[str, Any]
    headers: dict[str, str] = Field(default_factory=dict)
    max_attempts: int = Field(default=5, ge=1, le=20)


class WebhookIngestResponse(BaseModel):
    event_id: UUID
    idempotency_key: str
    status: str
    duplicate: bool


class DeliveryAttemptOut(BaseModel):
    attempt_number: int
    http_status: int | None
    response_body: str | None
    error_message: str | None
    duration_ms: int
    attempted_at: datetime


class WebhookDetailResponse(BaseModel):
    id: UUID
    idempotency_key: str
    source: str
    event_type: str
    target_url: str
    status: str
    attempt_count: int
    max_attempts: int
    next_attempt_at: datetime
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    attempts: list[DeliveryAttemptOut]


class ReplayResponse(BaseModel):
    event_id: UUID
    status: str
    message: str
