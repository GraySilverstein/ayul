"""Integration and concurrency tests for Phase 7 atomic QR claiming and outbox publishing."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.api.scans import ScanIngestRequest
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key, generate_qr_token
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    ClaimStatus,
    Kiosk,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
    Scan,
    ScanClaim,
    ScanStatus,
    User,
)
from ayul.workers.outbox_publisher import publish_pending_outbox_events


def _make_session_factory() -> async_sessionmaker[AsyncSession]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def _make_app(factory: async_sessionmaker[AsyncSession]):
    app = create_app()

    async def _override_db():
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    return app


async def _seed_user(factory: async_sessionmaker[AsyncSession]) -> User:
    user = User(external_id=f"usr-{uuid.uuid4().hex[:10]}", is_active=True)
    async with factory() as session:
        session.add(user)
        await session.commit()
        await session.refresh(user)
    return user


async def _seed_claimable_scan(
    factory: async_sessionmaker[AsyncSession], *, expires_in_seconds: int = 120
) -> tuple[Scan, str]:
    raw_key, prefix, key_hash = generate_api_key()
    raw_token, token_hash = generate_qr_token()
    now = datetime.now(UTC)
    kiosk = Kiosk(
        kiosk_code=f"KSK-{uuid.uuid4().hex[:8]}",
        api_key_prefix=prefix,
        api_key_hash=key_hash,
        is_active=True,
    )
    scan = Scan(
        kiosk_id=uuid.uuid4(),  # replaced below
        device_scan_id=f"dev-{uuid.uuid4().hex[:8]}",
        status=ScanStatus.RECEIVED,
        payload_schema_version="1.0",
        captured_at=now,
        received_at=now,
    )
    async with factory() as session:
        session.add(kiosk)
        await session.flush()
        scan.kiosk_id = kiosk.id
        session.add(scan)
        await session.flush()
        claim = ScanClaim(
            scan_id=scan.id,
            token_hash=token_hash,
            status=ClaimStatus.PENDING,
            expires_at=now + timedelta(seconds=expires_in_seconds),
        )
        session.add(claim)
        await session.commit()
        await session.refresh(scan)
    return scan, raw_token


def test_rejects_nan_and_infinite_measurement() -> None:
    for bad_value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            ScanIngestRequest(
                schema_version="1.0",
                device_scan_id="dev-nan",
                captured_at=datetime.now(UTC),
                measurements=[{"metric": "heart_rate", "value": bad_value, "unit": "bpm"}],
            )


@pytest.mark.asyncio
async def test_claim_valid_idempotent_conflict_and_authorization() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user1 = await _seed_user(factory)
    user2 = await _seed_user(factory)
    scan, raw_token = await _seed_claimable_scan(factory)
    idem_key = f"idem-{uuid.uuid4().hex[:8]}"

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Unauthorized without user header -> 401
        r0 = await client.post("/api/v1/scans/claim", json={"qr_token": raw_token})
        assert r0.status_code == 401

        # Invalid QR token -> 404
        r_bad = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user1.id)},
            json={"qr_token": "invalid-nonexistent-token-123456"},
        )
        assert r_bad.status_code == 404

        # Valid claim -> 200
        r1 = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user1.id), "Idempotency-Key": idem_key},
            json={"qr_token": raw_token},
        )
        assert r1.status_code == 200
        body = r1.json()
        assert body["scan_id"] == str(scan.id)
        assert body["ownership"] == "confirmed"
        assert body["results_url"] == f"/api/v1/scans/{scan.id}/results"

        # Lost-response retry with same Idempotency-Key -> 200 identical outcome
        r2 = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user1.id), "Idempotency-Key": idem_key},
            json={"qr_token": raw_token},
        )
        assert r2.status_code == 200
        assert r2.json() == body

        # Reusing same Idempotency-Key with different token -> 409
        r_idem_conflict = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user1.id), "Idempotency-Key": idem_key},
            json={"qr_token": "different-token-value-12345678"},
        )
        assert r_idem_conflict.status_code == 409

        # Owner can read status and results -> 200
        assert (
            await client.get(
                f"/api/v1/scans/{scan.id}/status",
                headers={"X-Dev-User-ID": str(user1.id)},
            )
        ).status_code == 200
        assert (
            await client.get(
                f"/api/v1/scans/{scan.id}/results",
                headers={"X-Dev-User-ID": str(user1.id)},
            )
        ).status_code == 200

        # Another user cannot read status or results -> 403
        assert (
            await client.get(
                f"/api/v1/scans/{scan.id}/status",
                headers={"X-Dev-User-ID": str(user2.id)},
            )
        ).status_code == 403
        assert (
            await client.get(
                f"/api/v1/scans/{scan.id}/results",
                headers={"X-Dev-User-ID": str(user2.id)},
            )
        ).status_code == 403

    # Verify exactly 1 processing job and 1 outbox event created
    async with factory() as session:
        job_count = (
            await session.execute(
                select(func.count(ProcessingJob.id)).where(ProcessingJob.scan_id == scan.id)
            )
        ).scalar_one()
        outbox_count = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(OutboxEvent.aggregate_id == scan.id)
            )
        ).scalar_one()
        assert job_count == 1
        assert outbox_count == 1


@pytest.mark.asyncio
async def test_expired_qr_returns_410() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user = await _seed_user(factory)
    _scan, raw_token = await _seed_claimable_scan(factory, expires_in_seconds=-10)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user.id)},
            json={"qr_token": raw_token},
        )
    assert resp.status_code == 410


@pytest.mark.asyncio
async def test_simultaneous_claims_two_users_only_one_wins() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user1 = await _seed_user(factory)
    user2 = await _seed_user(factory)
    scan, raw_token = await _seed_claimable_scan(factory)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1, r2 = await asyncio.gather(
            client.post(
                "/api/v1/scans/claim",
                headers={"X-Dev-User-ID": str(user1.id)},
                json={"qr_token": raw_token},
            ),
            client.post(
                "/api/v1/scans/claim",
                headers={"X-Dev-User-ID": str(user2.id)},
                json={"qr_token": raw_token},
            ),
        )

    statuses = sorted([r1.status_code, r2.status_code])
    assert statuses == [200, 409], f"Expected [200, 409], got {statuses}"

    async with factory() as session:
        db_scan = (await session.execute(select(Scan).where(Scan.id == scan.id))).scalar_one()
        assert db_scan.user_id in (user1.id, user2.id)
        job_count = (
            await session.execute(
                select(func.count(ProcessingJob.id)).where(ProcessingJob.scan_id == scan.id)
            )
        ).scalar_one()
        assert job_count == 1


@pytest.mark.asyncio
async def test_outbox_publisher_publishes_to_rabbitmq() -> None:
    factory = _make_session_factory()
    settings = get_settings()
    scan, _raw_token = await _seed_claimable_scan(factory)
    event_id = uuid.uuid4()

    async with factory() as session:
        session.add(
            OutboxEvent(
                id=event_id,
                aggregate_type="scan",
                aggregate_id=scan.id,
                event_type="scan.claimed",
                payload={"scan_id": str(scan.id)},
                status=OutboxStatus.PENDING,
                retry_count=0,
                max_retries=5,
            )
        )
        await session.commit()

    async with factory() as session:
        summary = await publish_pending_outbox_events(session=session, settings=settings)
    assert summary["published"] >= 1

    async with factory() as session:
        ev = (
            await session.execute(select(OutboxEvent).where(OutboxEvent.id == event_id))
        ).scalar_one()
        assert ev.status == OutboxStatus.PUBLISHED
        assert ev.published_at is not None
