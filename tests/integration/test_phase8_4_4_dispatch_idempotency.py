"""Phase 8.4.4 tests: execution generation, published-event duplicate prevention, and configurable backoff."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import Settings, get_settings
from ayul.infrastructure.models import AnalysisJob, JobStatus, OutboxEvent, OutboxStatus, User
from ayul.workers.celery_app import compute_retry_backoff_seconds, dispatch_due_jobs


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def test_compute_retry_backoff_uses_settings() -> None:
    custom = Settings(analysis_retry_base_delay_seconds=3, analysis_retry_max_delay_seconds=20)
    assert compute_retry_backoff_seconds(1, custom) == 6
    assert compute_retry_backoff_seconds(2, custom) == 12
    assert compute_retry_backoff_seconds(5, custom) == 20


@pytest.mark.asyncio
async def test_published_event_prevents_duplicate_dispatch_until_new_generation() -> None:
    engine, factory = _make_session_factory()
    past_time = datetime.now(UTC) - timedelta(seconds=10)

    async with factory() as session:
        user = User(external_id=f"usr-844-{uuid.uuid4().hex[:8]}", is_active=True)
        session.add(user)
        await session.flush()
        job = AnalysisJob(
            user_id=user.id,
            idempotency_key=f"gen-844-{uuid.uuid4().hex[:8]}",
            status=JobStatus.PENDING,
            attempt_count=0,
            max_retries=5,
            scheduled_at=past_time,
            execution_generation=0,
            dispatched_generation=None,
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    # First dispatch creates 1 event for generation 0
    await asyncio.to_thread(dispatch_due_jobs, 20)

    # Mark that OutboxEvent as PUBLISHED while job remains PENDING
    async with factory() as session:
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.aggregate_id == job_id)
            .values(status=OutboxStatus.PUBLISHED)
        )
        await session.commit()

    # Repeated dispatcher runs must NOT create another event for generation 0
    await asyncio.to_thread(dispatch_due_jobs, 20)
    await asyncio.to_thread(dispatch_due_jobs, 20)

    async with factory() as session:
        cnt = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(OutboxEvent.aggregate_id == job_id)
            )
        ).scalar_one()
        assert cnt == 1

        # Advance to execution_generation = 1 -> exactly 1 new event should be created
        await session.execute(
            update(AnalysisJob).where(AnalysisJob.id == job_id).values(execution_generation=1)
        )
        await session.commit()

    await asyncio.to_thread(dispatch_due_jobs, 20)

    async with factory() as session:
        cnt2 = (
            await session.execute(
                select(func.count(OutboxEvent.id)).where(OutboxEvent.aggregate_id == job_id)
            )
        ).scalar_one()
        db_job = (await session.execute(select(AnalysisJob).where(AnalysisJob.id == job_id))).scalar_one()
        assert cnt2 == 2
        assert db_job.dispatched_generation == 1

    await engine.dispose()
