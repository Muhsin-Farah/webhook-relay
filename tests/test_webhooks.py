import uuid

import httpx
import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport

from app.main import app


@pytest.mark.asyncio
async def test_ingest_idempotency_prevents_duplicate_jobs() -> None:
    """Submitting the same X-Idempotency-Key twice must return 202 then 200."""
    idem_key = f"evt_{uuid.uuid4()}"
    payload = {
        "source": "stripe",
        "event_type": "invoice.paid",
        "target_url": "https://example.com/webhooks/receive",
        "payload": {"amount": 4900, "currency": "GBP"},
    }

    async with LifespanManager(app):
        transport = ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            first = await client.post(
                "/api/v1/webhooks",
                json=payload,
                headers={"X-Idempotency-Key": idem_key},
            )
            assert first.status_code == 202
            first_data = first.json()
            assert first_data["duplicate"] is False

            second = await client.post(
                "/api/v1/webhooks",
                json=payload,
                headers={"X-Idempotency-Key": idem_key},
            )
            assert second.status_code == 200
            second_data = second.json()
            assert second_data["duplicate"] is True
            assert second_data["event_id"] == first_data["event_id"]
