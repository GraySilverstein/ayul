"""Celery application, Beat schedule, and idempotent scan processing tasks."""

from __future__ import annotations

import asyncio
import uuid

from celery import Celery
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from ayul.core.config import get_settings
from ayul.infrastructure.database import async_session_factory, utc_now
from ayul.infrastructure.models import JobStatus, ProcessingJob, Scan, ScanResult, ScanStatus
from ayul.workers.outbox_publisher import publish_pending_outbox_events

settings = get_settings()

celery_app = Celery(
    "ayul",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_reject_on_worker_lost=True,
    task_default_queue="ayul.default",
    broker_connection_retry_on_startup=True,
    beat_schedule={
        "dispatch-outbox-every-5s": {
            "task": "ayul.outbox.dispatch_pending",
            "schedule": 5.0,
        },
    },
)

_sync_engine = create_engine(settings.database_url_sync, pool_pre_ping=True)


@celery_app.task(name="ayul.health.ping")
def ping() -> dict[str, str]:
    """Lightweight worker health task."""
    return {"status": "ok"}


@celery_app.task(name="ayul.outbox.dispatch_pending")
def dispatch_outbox() -> dict[str, int]:
    """Poll pending/expired-lease outbox events and publish to RabbitMQ."""

    async def _run() -> dict[str, int]:
        async with async_session_factory() as session:
            return await publish_pending_outbox_events(session=session, settings=get_settings())

    return asyncio.run(_run())


@celery_app.task(
    name="ayul.scans.process_claimed",
    bind=True,
    autoretry_for=(Exception,),
    retry_backoff=True,
    max_retries=3,
)
def process_claimed_scan(self, scan_id: str, job_id: str, idempotency_key: str) -> dict[str, str]:
    """Idempotently execute baseline processing for a claimed scan.

    Does not fabricate clinical interpretations; records normalized baseline metadata only.
    """
    scan_uuid = uuid.UUID(scan_id)
    job_uuid = uuid.UUID(job_id)

    with Session(_sync_engine) as session:
        job = session.execute(
            select(ProcessingJob).where(ProcessingJob.id == job_uuid).with_for_update()
        ).scalar_one_or_none()
        if job is None:
            return {"scan_id": scan_id, "job_id": job_id, "status": "job_not_found"}

        if job.status == JobStatus.COMPLETED:
            return {"scan_id": scan_id, "job_id": job_id, "status": "already_completed"}

        scan = session.execute(
            select(Scan).where(Scan.id == scan_uuid).with_for_update()
        ).scalar_one_or_none()
        if scan is None or scan.user_id is None:
            job.status = JobStatus.FAILED
            job.last_error = "Scan missing or not owned by a user."
            session.commit()
            return {"scan_id": scan_id, "job_id": job_id, "status": "failed"}

        now = utc_now()
        job.status = JobStatus.RUNNING
        job.attempt_count += 1
        job.started_at = job.started_at or now
        session.flush()

        existing_result = session.execute(
            select(ScanResult).where(ScanResult.scan_id == scan_uuid, ScanResult.version == 1)
        ).scalar_one_or_none()

        if existing_result is None:
            session.add(
                ScanResult(
                    scan_id=scan_uuid,
                    version=1,
                    summary_metrics={
                        "schema_version": scan.payload_schema_version,
                        "checksum_sha256": scan.payload_checksum_sha256,
                        "processor": "baseline_v1",
                    },
                    computed_at=now,
                )
            )

        scan.status = ScanStatus.PROCESSED
        job.status = JobStatus.COMPLETED
        job.completed_at = now
        job.last_error = None
        session.commit()

    return {
        "scan_id": scan_id,
        "job_id": job_id,
        "idempotency_key": idempotency_key,
        "status": "completed",
    }
