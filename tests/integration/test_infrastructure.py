"""Integration tests against real PostgreSQL, Redis, and RabbitMQ services."""

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.infrastructure.database import engine
from ayul.infrastructure.health import check_postgres, check_rabbitmq, check_redis

EXPECTED_TABLES = {
    "users",
    "kiosks",
    "scans",
    "scan_claims",
    "scan_payload_metadata",
    "scan_results",
    "processing_jobs",
    "outbox_events",
}


@pytest.mark.asyncio
async def test_postgres_connectivity() -> None:
    status = await check_postgres()
    await engine.dispose()
    assert status == "ok"


@pytest.mark.asyncio
async def test_migrations_applied() -> None:
    settings = get_settings()
    test_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    try:
        async with test_engine.connect() as conn:
            result = await conn.execute(
                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
            )
            tables = {row[0] for row in result.fetchall()}
    finally:
        await test_engine.dispose()
    assert EXPECTED_TABLES.issubset(tables)


@pytest.mark.asyncio
async def test_redis_connectivity() -> None:
    settings = get_settings()
    status = await check_redis(settings)
    assert status == "ok"


@pytest.mark.asyncio
async def test_rabbitmq_connectivity() -> None:
    settings = get_settings()
    status = await check_rabbitmq(settings)
    assert status == "ok"


@pytest.mark.asyncio
async def test_health_ready_endpoint() -> None:
    async with httpx.AsyncClient(base_url="http://localhost:8000", timeout=10.0) as client:
        resp = await client.get("/health/ready")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["dependencies"] == {
        "postgres": "ok",
        "redis": "ok",
        "rabbitmq": "ok",
    }
