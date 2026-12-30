"""Phase 7.1 integration tests for concurrent idempotency, lease recovery, and processing."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key, generate_qr_token
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    ClaimStatus,
    JobStatus,
    Kiosk,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
    Scan,
    ScanClaim,
    ScanResult,
    ScanStatus,
    User,
)
from ayul.workers.celery_app import process_claimed_scan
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
    _raw_key, prefix, key_hash = generate_api_key()
    raw_token, token_hash = generate_qr_token()
    now = datetime.now(UTC)
    kiosk = Kiosk(
        kiosk_code=f"KSK-{uuid.uuid4().hex[:8]}",
        api_key_prefix=prefix,
        api_key_hash=key_hash,
        is_active=True,
    )
    async with factory() as session:
        session.add(kiosk)
        await session.flush()
        scan = Scan(
            kiosk_id=kiosk.id,
            device_scan_id=f"dev-{uuid.uuid4().hex[:8]}",
            status=ScanStatus.RECEIVED,
            payload_schema_version="1.0",
            payload_checksum_sha256="abc123",
            captured_at=now,
            received_at=now,
        )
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


def test_rate_limit_default_is_fail_closed() -> None:
    settings = get_settings()
    assert settings.kiosk_rate_limit_fail_open is False


@pytest.mark.asyncio
async def test_concurrent_same_idempotency_key_converges() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user = await _seed_user(factory)
    scan, raw_token = await _seed_claimable_scan(factory)
    idem_key = f"idem-race-{uuid.uuid4().hex[:8]}"

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1, r2 = await asyncio.gather(
            client.post(
                "/api/v1/scans/claim",
                headers={"X-Dev-User-ID": str(user.id), "Idempotency-Key": idem_key},
                json={"qr_token": raw_token},
            ),
            client.post(
                "/api/v1/scans/claim",
                headers={"X-Dev-User-ID": str(user.id), "Idempotency-Key": idem_key},
                json={"qr_token": raw_token},
            ),
        )

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r1.json() == r2.json()
    assert r1.json()["scan_id"] == str(scan.id)

    async with factory() as session:
        job_count = (
            await session.execute(
                select(func.count(ProcessingJob.id)).where(ProcessingJob.scan_id == scan.id)
            )
        ).scalar_one()
        assert job_count == 1


@pytest.mark.asyncio
async def test_invalid_idempotency_key_rejected() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user = await _seed_user(factory)
    _scan, raw_token = await _seed_claimable_scan(factory)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user.id), "Idempotency-Key": "bad key with spaces!"},
            json={"qr_token": raw_token},
        )
    assert resp.status_code == 409


@pytest.mark.asyncio
async def test_outbox_expired_lease_recovery() -> None:
    factory = _make_session_factory()
    settings = get_settings()
    scan, _raw_token = await _seed_claimable_scan(factory)
    event_id = uuid.uuid4()
    expired_lock = datetime.now(UTC) - timedelta(seconds=settings.outbox_lease_seconds + 30)

    async with factory() as session:
        session.add(
            OutboxEvent(
                id=event_id,
                aggregate_type="scan",
                aggregate_id=scan.id,
                event_type="scan.claimed",
                payload={"scan_id": str(scan.id)},
                status=OutboxStatus.PENDING,
                locked_at=expired_lock,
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
        assert ev.locked_at is None


@pytest.mark.asyncio
async def test_process_claimed_scan_is_idempotent() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    user = await _seed_user(factory)
    scan, raw_token = await _seed_claimable_scan(factory)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user.id)},
            json={"qr_token": raw_token},
        )
    assert resp.status_code == 200

    import hashlib
    import json
    from ayul.infrastructure.models import ScanPayloadMetadata
    from ayul.infrastructure.storage import S3ObjectStorage

    settings = get_settings()
    storage = S3ObjectStorage(settings)
    raw_bytes = json.dumps(
        {
            "schema_version": "1.0",
            "measurements": [{"metric": "heart_rate", "value": 72, "unit": "bpm"}],
        }
    ).encode("utf-8")
    sha = hashlib.sha256(raw_bytes).hexdigest()
    key = f"tests/71-{uuid.uuid4().hex}.json"
    storage_uri = await storage.put_object(key, raw_bytes, "application/json", sha)

    async with factory() as session:
        session.add(
            ScanPayloadMetadata(
                scan_id=scan.id,
                storage_uri=storage_uri,
                content_type="application/json",
                size_bytes=len(raw_bytes),
                checksum_sha256=sha,
            )
        )
        job = (
            await session.execute(select(ProcessingJob).where(ProcessingJob.scan_id == scan.id))
        ).scalar_one()
        await session.commit()

    # First execution completes job and creates ScanResult v1
    res1 = await asyncio.to_thread(
        process_claimed_scan, str(scan.id), str(job.id), job.idempotency_key
    )
    assert res1["status"] == "completed"

    # Duplicate delivery returns already_completed and creates no duplicate result
    res2 = await asyncio.to_thread(
        process_claimed_scan, str(scan.id), str(job.id), job.idempotency_key
    )
    assert res2["status"] == "already_completed"
    await storage.delete_object(key)

    async with factory() as session:
        db_job = (
            await session.execute(select(ProcessingJob).where(ProcessingJob.id == job.id))
        ).scalar_one()
        db_scan = (await session.execute(select(Scan).where(Scan.id == scan.id))).scalar_one()
        result_count = (
            await session.execute(
                select(func.count(ScanResult.id)).where(ScanResult.scan_id == scan.id)
            )
        ).scalar_one()
        assert db_job.status == JobStatus.COMPLETED
        assert db_scan.status == ScanStatus.PROCESSED
        assert result_count == 1
