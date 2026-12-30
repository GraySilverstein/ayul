"""Dependency health checks for PostgreSQL, Redis, and RabbitMQ."""

import asyncio
from typing import Literal

import aio_pika
import redis.asyncio as aioredis
from sqlalchemy import text

from ayul.core.config import Settings
from ayul.infrastructure.database import engine

CheckStatus = Literal["ok", "error"]


async def check_postgres(timeout: float = 3.0) -> CheckStatus:
    """Verify PostgreSQL accepts connections and executes SELECT 1."""
    try:
        async with asyncio.timeout(timeout):
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        return "ok"
    except Exception:
        return "error"


async def check_redis(settings: Settings, timeout: float = 3.0) -> CheckStatus:
    """Verify Redis responds to PING."""
    client = aioredis.from_url(settings.redis_url, socket_connect_timeout=timeout)
    try:
        async with asyncio.timeout(timeout):
            pong = await client.ping()
        return "ok" if pong else "error"
    except Exception:
        return "error"
    finally:
        await client.aclose()


async def check_rabbitmq(settings: Settings, timeout: float = 3.0) -> CheckStatus:
    """Verify RabbitMQ accepts AMQP connections."""
    try:
        async with asyncio.timeout(timeout):
            conn = await aio_pika.connect_robust(settings.rabbitmq_url)
            await conn.close()
        return "ok"
    except Exception:
        return "error"


async def check_all_dependencies(settings: Settings) -> dict[str, CheckStatus]:
    """Run all required dependency readiness checks concurrently."""
    pg_status, redis_status, mq_status = await asyncio.gather(
        check_postgres(),
        check_redis(settings),
        check_rabbitmq(settings),
    )
    return {
        "postgres": pg_status,
        "redis": redis_status,
        "rabbitmq": mq_status,
    }
