"""Kiosk authentication, rate limiting, and audit event recording."""

from __future__ import annotations

import time
import uuid

import redis.asyncio as aioredis
import structlog
from fastapi import Depends, Header, HTTPException, Request, status
from prometheus_client import Counter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.core.config import get_settings
from ayul.domain.security import verify_secret
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import AuthAuditEvent, Kiosk

logger = structlog.get_logger(__name__)

RATE_LIMIT_ERROR_COUNTER = Counter(
    "ayul_kiosk_rate_limit_errors_total",
    "Total Redis rate-limit check failures",
)


async def _record_audit_event(
    session: AsyncSession,
    *,
    kiosk_id: uuid.UUID | None,
    kiosk_code: str | None,
    event_type: str,
    reason: str | None,
    ip_address: str | None,
) -> None:
    """Persist an authentication audit event."""
    event = AuthAuditEvent(
        kiosk_id=kiosk_id,
        kiosk_code=kiosk_code,
        event_type=event_type,
        reason=reason,
        ip_address=ip_address,
    )
    session.add(event)
    await session.commit()


async def _check_rate_limit(kiosk_code: str, limit_per_minute: int) -> bool:
    """Check per-kiosk rate limit using Redis. Policy on Redis error is configurable."""
    settings = get_settings()
    bucket = int(time.time() // 60)
    key = f"ayul:rl:kiosk:{kiosk_code}:{bucket}"
    client = aioredis.from_url(settings.redis_url, socket_connect_timeout=1.5)
    try:
        count = await client.incr(key)
        if count == 1:
            await client.expire(key, 65)
        return int(count) <= limit_per_minute
    except Exception as exc:
        RATE_LIMIT_ERROR_COUNTER.inc()
        logger.warning(
            "kiosk_rate_limit_redis_error",
            kiosk_code=kiosk_code,
            fail_open=settings.kiosk_rate_limit_fail_open,
            error_type=type(exc).__name__,
        )
        return settings.kiosk_rate_limit_fail_open
    finally:
        await client.aclose()


async def authenticate_kiosk(
    request: Request,
    x_kiosk_code: str | None = Header(default=None, alias="X-Kiosk-Code"),
    x_kiosk_api_key: str | None = Header(default=None, alias="X-Kiosk-API-Key"),
    session: AsyncSession = Depends(get_db_session),
) -> Kiosk:
    """Authenticate a kiosk device via X-Kiosk-Code and X-Kiosk-API-Key headers."""
    client_ip = request.client.host if request.client else None

    if not x_kiosk_code or not x_kiosk_api_key:
        await _record_audit_event(
            session,
            kiosk_id=None,
            kiosk_code=x_kiosk_code,
            event_type="auth_failed",
            reason="missing_credentials",
            ip_address=client_ip,
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing kiosk authentication credentials.",
        )

    result = await session.execute(select(Kiosk).where(Kiosk.kiosk_code == x_kiosk_code))
    kiosk = result.scalar_one_or_none()

    if kiosk is None or not kiosk.api_key_hash or not verify_secret(
        x_kiosk_api_key, kiosk.api_key_hash
    ):
        await _record_audit_event(
            session,
            kiosk_id=kiosk.id if kiosk else None,
            kiosk_code=x_kiosk_code,
            event_type="auth_failed",
            reason="invalid_credentials",
            ip_address=client_ip,
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid kiosk credentials.",
        )

    if not kiosk.is_active or kiosk.revoked_at is not None:
        await _record_audit_event(
            session,
            kiosk_id=kiosk.id,
            kiosk_code=kiosk.kiosk_code,
            event_type="auth_denied",
            reason="kiosk_revoked_or_inactive",
            ip_address=client_ip,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Kiosk is inactive or revoked.",
        )

    settings = get_settings()
    allowed = await _check_rate_limit(kiosk.kiosk_code, settings.kiosk_rate_limit_per_minute)
    if not allowed:
        await _record_audit_event(
            session,
            kiosk_id=kiosk.id,
            kiosk_code=kiosk.kiosk_code,
            event_type="rate_limited",
            reason="rate_limit_exceeded",
            ip_address=client_ip,
        )
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded for kiosk.",
        )

    await _record_audit_event(
        session,
        kiosk_id=kiosk.id,
        kiosk_code=kiosk.kiosk_code,
        event_type="auth_succeeded",
        reason=None,
        ip_address=client_ip,
    )
    return kiosk
