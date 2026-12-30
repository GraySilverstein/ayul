"""Phase 8.4.1 tests: atomic job claiming, concurrent duplicate execution, Beat recovery, and lease fencing."""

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
from ayul.domain.security import generate_api_key
from ayul.infrastructure.models import (
    AnalysisJob,
    JobStatus,
    Kiosk,
    LongitudinalAnalysis,
    NormalizedMeasurement,
    Scan,
    ScanStatus,
    User,
)
from ayul.workers.celery_app import celery_app, process_analysis, recover_stale_jobs


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def test_beat_schedule_includes_stale_job_recovery() -> None:
    schedule = celery_app.conf.beat_schedule
    assert "recover-stale-analysis-jobs-every-30s" in schedule
    assert schedule["recover-stale-analysis-jobs-every-30s"]["task"] == "ayul.longitudinal.recover_stale_jobs"


@pytest.mark.asyncio
async def test_concurrent_duplicate_process_analysis_executes_once() -> None:
    engine, factory = _make_session_factory()
    _raw, prefix, key_hash = generate_api_key()
    now = datetime.now(UTC)

    async with factory() as session:
        user = User(external_id=f"usr-841-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-841-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user, kiosk])
        await session.flush()
        scan = Scan(
            kiosk_id=kiosk.id,
            device_scan_id=f"dev-841-{uuid.uuid4().hex[:8]}",
            user_id=user.id,
            status=ScanStatus.PROCESSED,
            payload_schema_version="1.0",
            captured_at=now,
            received_at=now,
        )
        session.add(scan)
        await session.flush()
        session.add(
            NormalizedMeasurement(
                user_id=user.id,
                scan_id=scan.id,
                metric="heart_rate",
                value=72.0,
                canonical_unit="bpm",
                original_value=72.0,
                original_unit="bpm",
                captured_at=now,
                received_at=now,
                source_schema_version="1.0",
            )
        )
        aj = AnalysisJob(
            user_id=user.id,
            trigger_scan_id=scan.id,
            idempotency_key=f"analysis:841:{scan.id}",
            status=JobStatus.PENDING,
            attempt_count=0,
            max_retries=5,
        )
        session.add(aj)
        await session.commit()
        user_id, scan_id, aj_id, aj_idem = user.id, scan.id, aj.id, aj.idempotency_key

    def _invoke(_: int) -> dict[str, str]:
        return process_analysis(str(aj_id), str(user_id), str(scan_id), aj_idem)

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(_invoke, range(5)))

    completed = [r for r in results if r["status"] == "completed"]
    rejected = [r for r in results if r["status"] in ("already_running", "already_completed")]
    assert len(completed) == 1, f"Expected exactly 1 completed, got: {results}"
    assert len(rejected) == 4, f"Expected 4 rejected duplicates, got: {results}"

    async with factory() as session:
        cnt = (
            await session.execute(
                select(func.count(LongitudinalAnalysis.id)).where(
                    LongitudinalAnalysis.user_id == user_id
                )
            )
        ).scalar_one()
        assert cnt == 1
        db_job = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == aj_id))).scalar_one()
        assert db_job.status == JobStatus.COMPLETED
        assert db_job.attempt_count == 1
        assert db_job.lease_token is None

    await engine.dispose()


@pytest.mark.asyncio
async def test_failed_job_not_silently_restarted_and_lease_token_cleared_on_recovery() -> None:
    engine, factory = _make_session_factory()
    stale_time = datetime.now(UTC) - timedelta(seconds=300)

    async with factory() as session:
        user = User(external_id=f"usr-841f-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add(user)
        await session.flush()

        failed_job = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"fail-term-{uuid.uuid4().hex[:8]}",
            status=JobStatus.FAILED,
            attempt_count=5,
            max_retries=5,
            last_error="Terminal failure",
        )
        stale_job = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"stale-tok-{uuid.uuid4().hex[:8]}",
            status=JobStatus.RUNNING,
            attempt_count=1,
            max_retries=5,
            locked_at=stale_time,
            lease_token="old-worker-token-abc",
        )
        session.add_all([failed_job, stale_job])
        await session.commit()
        user_id, failed_id, failed_idem, stale_id = (
            user.id,
            failed_job.id,
            failed_job.idempotency_key,
            stale_job.id,
        )

    res = await asyncio.to_thread(
        process_analysis, str(failed_id), str(user_id), None, failed_idem
    )
    assert res["status"] == "failed_terminal"

    await asyncio.to_thread(recover_stale_jobs, 120)
    async with factory() as session:
        db_stale = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == stale_id))).scalar_one()
        assert db_stale.status == JobStatus.PENDING
        assert db_stale.lease_token is None
        assert db_stale.locked_at is None

    await engine.dispose()
