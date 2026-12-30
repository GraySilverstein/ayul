"""Phase 8.4.3 tests: retry backoff enforcement, due-job dispatch, and Beat schedule."""

from __future__ import annotations

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.infrastructure.models import AnalysisJob, JobStatus, OutboxEvent, OutboxStatus, User
from ayul.workers.celery_app import celery_app, dispatch_due_jobs, process_analysis


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def test_beat_schedule_includes_due_job_dispatcher() -> None:
    schedule = celery_app.conf.beat_schedule
    assert "dispatch-due-analysis-jobs-every-5s" in schedule
    assert schedule["dispatch-due-analysis-jobs-every-5s"]["task"] == "ayul.longitudinal.dispatch_due_jobs"


@pytest.mark.asyncio
async def test_backoff_enforcement_and_concurrent_due_dispatch() -> None:
    engine, factory = _make_session_factory()
    future_time = datetime.now(UTC) + timedelta(minutes=10)
    past_time = datetime.now(UTC) - timedelta(seconds=10)

    async with factory() as session:
        user = User(external_id=f"usr-843-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add(user)
        await session.flush()
        job = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"due-843-{uuid.uuid4().hex[:8]}",
            status=JobStatus.PENDING,
            attempt_count=1,
            max_retries=5,
            scheduled_at=future_time,
        )
        session.add(job)
        await session.commit()
        user_id, job_id, idem = user.id, job.id, job.idempotency_key

    # 1. Not due yet -> dispatch creates no event, process_analysis returns not_yet_due
    await asyncio.to_thread(dispatch_due_jobs, 20)
    res = await asyncio.to_thread(process_analysis, str(job_id), str(user_id), None, idem)
    assert res["status"] == "not_yet_due"

    async with factory() as session:
        ev_cnt = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(OutboxEvent.aggregate_id == job_id)
            )
        ).scalar_one()
        assert ev_cnt == 0
        db_job = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == job_id))).scalar_one()
        assert db_job.attempt_count == 1

    # 2. Move scheduled_at into the past and run 4 concurrent dispatchers
    async with factory() as session:
        await session.execute(
            update(AnalysisJob).where(AnalysisJob.id == job_id).values(scheduled_at=past_time)
        )
        await session.commit()

    def _dispatch(_: int) -> dict[str, int]:
        return dispatch_due_jobs(20)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(_dispatch, range(4)))

    async with factory() as session:
        ev_cnt = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(
                    OutboxEvent.aggregate_id == job_id,
                    OutboxEvent.event_type == "longitudinal.analysis.requested",
                    OutboxEvent.status == OutboxStatus.PENDING,
                )
            )
        ).scalar_one()
        assert ev_cnt == 1

    await engine.dispose()
