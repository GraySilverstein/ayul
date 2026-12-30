"""Phase 8.4.2 tests: durable retry outbox redispatch, retry classification, event identity validation, and concurrent recovery."""

from __future__ import annotations

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.infrastructure.models import AnalysisJob, JobStatus, OutboxEvent, User
from ayul.workers.celery_app import (
    ANALYSIS_EVENT_IDENTITY_MISMATCHES,
    PermanentAnalysisError,
    _is_permanent_failure,
    process_analysis,
    recover_stale_jobs,
)


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def test_retry_classification() -> None:
    assert _is_permanent_failure(PermanentAnalysisError("bad data")) is True
    assert _is_permanent_failure(ValueError("invalid")) is True
    assert _is_permanent_failure(ConnectionError("db down")) is False
    assert _is_permanent_failure(TimeoutError("timeout")) is False


@pytest.mark.asyncio
async def test_event_identity_mismatch_rejected_without_mutation() -> None:
    engine, factory = _make_session_factory()
    async with factory() as session:
        u1 = User(external_id=f"usr-842a-{uuid.uuid4().hex[:8]}", is_active=True)
        u2 = User(external_id=f"usr-842b-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add_all([u1, u2])
        await session.flush()
        job = AnalysisJob(
            user_id=u1.id,
            idempotency_key=f"idem-842-{uuid.uuid4().hex[:8]}",
            status=JobStatus.PENDING,
            attempt_count=0,
            max_retries=5,
        )
        session.add(job)
        await session.commit()
        u1_id, u2_id, job_id, idem = u1.id, u2.id, job.id, job.idempotency_key

    before = ANALYSIS_EVENT_IDENTITY_MISMATCHES._value.get()

    # Mismatched user_id
    r_user = await asyncio.to_thread(process_analysis, str(job_id), str(u2_id), None, idem)
    assert r_user["status"] == "event_identity_mismatch"

    # Mismatched trigger_scan_id
    r_scan = await asyncio.to_thread(
        process_analysis, str(job_id), str(u1_id), str(uuid.uuid4()), idem
    )
    assert r_scan["status"] == "event_identity_mismatch"

    # Mismatched idempotency_key
    r_idem = await asyncio.to_thread(
        process_analysis, str(job_id), str(u1_id), None, "wrong-key"
    )
    assert r_idem["status"] == "event_identity_mismatch"

    assert ANALYSIS_EVENT_IDENTITY_MISMATCHES._value.get() == before + 3

    async with factory() as session:
        db_job = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.PENDING
        assert db_job.attempt_count == 0

    await engine.dispose()


@pytest.mark.asyncio
async def test_stale_recovery_creates_durable_retry_outbox_event_once_under_concurrency() -> None:
    engine, factory = _make_session_factory()
    stale_time = datetime.now(UTC) - timedelta(seconds=300)

    async with factory() as session:
        user = User(external_id=f"usr-842r-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add(user)
        await session.flush()
        job = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"stale-842-{uuid.uuid4().hex[:8]}",
            status=JobStatus.RUNNING,
            attempt_count=1,
            max_retries=5,
            locked_at=stale_time,
            lease_token="dead-worker-lease",
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    def _recover(_: int) -> dict[str, int]:
        return recover_stale_jobs(120)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(_recover, range(4)))

    async with factory() as session:
        db_job = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.PENDING
        assert db_job.lease_token is None
        assert db_job.locked_at is None

        outbox_cnt = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(
                    OutboxEvent.aggregate_id == job_id,
                    OutboxEvent.event_type == "longitudinal.analysis.requested",
                )
            )
        ).scalar_one()
        assert outbox_cnt == 1

    await engine.dispose()
