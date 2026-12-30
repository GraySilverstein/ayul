"""Phase 8.4 integration tests: AnalysisJob, outbox scheduling, duplicate delivery, stale recovery, and job APIs."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    AnalysisJob,
    JobStatus,
    Kiosk,
    LongitudinalAnalysis,
    OutboxEvent,
    ProcessingJob,
    Scan,
    ScanPayloadMetadata,
    ScanStatus,
    User,
)
from ayul.infrastructure.storage import S3ObjectStorage
from ayul.workers.celery_app import process_analysis, process_claimed_scan, recover_stale_jobs


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def _make_app(factory: async_sessionmaker[AsyncSession]):
    app = create_app()

    async def _override_db():
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    return app


@pytest.mark.asyncio
async def test_analysis_job_transactional_outbox_duplicate_and_api_isolation() -> None:
    settings = get_settings()
    engine, factory = _make_session_factory()
    app = _make_app(factory)
    storage = S3ObjectStorage(settings)
    _raw, prefix, key_hash = generate_api_key()
    now = datetime.now(UTC)

    raw_bytes = json.dumps(
        {
            "schema_version": "1.0",
            "measurements": [{"metric": "heart_rate", "value": 76.0, "unit": "bpm"}],
        }
    ).encode("utf-8")
    sha = hashlib.sha256(raw_bytes).hexdigest()
    s3_key = f"tests/84-{uuid.uuid4().hex}.json"
    storage_uri = await storage.put_object(s3_key, raw_bytes, "application/json", sha)

    async with factory() as session:
        u1 = User(external_id=f"usr-84a-{uuid.uuid4().hex[:8]}", is_active=True)
        u2 = User(external_id=f"usr-84b-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-84-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([u1, u2, kiosk])
        await session.flush()
        scan = Scan(
            kiosk_id=kiosk.id,
            device_scan_id=f"dev-84-{uuid.uuid4().hex[:8]}",
            user_id=u1.id,
            status=ScanStatus.CLAIMED,
            payload_schema_version="1.0",
            payload_checksum_sha256=sha,
            captured_at=now,
            received_at=now,
        )
        session.add(scan)
        await session.flush()
        session.add(
            ScanPayloadMetadata(
                scan_id=scan.id,
                storage_uri=storage_uri,
                content_type="application/json",
                size_bytes=len(raw_bytes),
                checksum_sha256=sha,
            )
        )
        pjob = ProcessingJob(
            scan_id=scan.id,
            job_type="scan.claimed.process",
            idempotency_key=f"scan_claim:{scan.id}",
            status=JobStatus.PENDING,
            attempt_count=0,
            scheduled_at=now,
        )
        session.add(pjob)
        await session.commit()
        u1_id, u2_id, scan_id, pjob_id, pjob_idem = u1.id, u2.id, scan.id, pjob.id, pjob.idempotency_key

    # 1. Process scan -> creates AnalysisJob + OutboxEvent transactionally
    res = await asyncio.to_thread(process_claimed_scan, str(scan_id), str(pjob_id), pjob_idem)
    assert res["status"] == "completed"

    async with factory() as session:
        aj = (
            await session.execute(select(AnalysisJob).where(AnalysisJob.trigger_scan_id == scan_id))
        ).scalar_one()
        ev = (
            await session.execute(
                select(OutboxEvent).where(
                    OutboxEvent.aggregate_id == aj.id,
                    OutboxEvent.event_type == "longitudinal.analysis.requested",
                )
            )
        ).scalar_one()
        assert aj.status == JobStatus.PENDING
        assert ev.payload["analysis_job_id"] == str(aj.id)
        aj_id, aj_idem = aj.id, aj.idempotency_key

    # 2. Execute analysis task twice -> second is idempotent, only 1 analysis version created
    a1 = await asyncio.to_thread(process_analysis, str(aj_id), str(u1_id), str(scan_id), aj_idem)
    assert a1["status"] == "completed"
    a2 = await asyncio.to_thread(process_analysis, str(aj_id), str(u1_id), str(scan_id), aj_idem)
    assert a2["status"] == "already_completed"
    assert a2["analysis_id"] == a1["analysis_id"]

    async with factory() as session:
        cnt = (
            await session.execute(
                select(func.count(LongitudinalAnalysis.id)).where(
                    LongitudinalAnalysis.user_id == u1_id
                )
            )
        ).scalar_one()
        assert cnt == 1

    # 3. Verify authenticated API & tenant isolation
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_list = await client.get("/api/v1/longitudinal/jobs", headers={"X-Dev-User-ID": str(u1_id)})
        assert r_list.status_code == 200
        assert len(r_list.json()["items"]) == 1

        r_one = await client.get(
            f"/api/v1/longitudinal/jobs/{aj_id}", headers={"X-Dev-User-ID": str(u1_id)}
        )
        assert r_one.status_code == 200
        assert r_one.json()["status"] == "completed"

        r_denied = await client.get(
            f"/api/v1/longitudinal/jobs/{aj_id}", headers={"X-Dev-User-ID": str(u2_id)}
        )
        assert r_denied.status_code == 403

    await storage.delete_object(s3_key)
    await engine.dispose()


@pytest.mark.asyncio
async def test_stale_running_analysis_job_recovery() -> None:
    engine, factory = _make_session_factory()
    now = datetime.now(UTC)
    stale_time = now - timedelta(seconds=300)

    async with factory() as session:
        user = User(external_id=f"usr-stale-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add(user)
        await session.flush()

        recoverable = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"stale-rec-{uuid.uuid4().hex[:8]}",
            status=JobStatus.RUNNING,
            attempt_count=1,
            max_retries=5,
            locked_at=stale_time,
        )
        exhausted = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"stale-exh-{uuid.uuid4().hex[:8]}",
            status=JobStatus.RUNNING,
            attempt_count=5,
            max_retries=5,
            locked_at=stale_time,
        )
        session.add_all([recoverable, exhausted])
        await session.commit()
        rec_id, exh_id = recoverable.id, exhausted.id

    summary = await asyncio.to_thread(recover_stale_jobs, 120)
    assert summary["requeued"] >= 1
    assert summary["failed"] >= 1

    async with factory() as session:
        db_rec = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == rec_id))).scalar_one()
        db_exh = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == exh_id))).scalar_one()
        assert db_rec.status == JobStatus.PENDING
        assert db_rec.locked_at is None
        assert db_exh.status == JobStatus.FAILED
        assert db_exh.last_error is not None

    await engine.dispose()
