"""Celery application, Beat schedule, and idempotent scan processing tasks."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import uuid

from celery import Celery
from prometheus_client import Counter
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from ayul.core.config import get_settings
from ayul.infrastructure.database import async_session_factory, utc_now
from ayul.infrastructure.models import (
    JobStatus,
    NormalizedMeasurement,
    ProcessingJob,
    Scan,
    ScanPayloadMetadata,
    ScanResult,
    ScanStatus,
)
from ayul.infrastructure.storage import ObjectStorageError, S3ObjectStorage
from ayul.services.longitudinal import run_longitudinal_analysis_for_user
from ayul.workers.outbox_publisher import publish_pending_outbox_events

settings = get_settings()

PAYLOAD_RETRIEVAL_FAILURES = Counter(
    "ayul_payload_retrieval_failures_total",
    "Total payload retrieval failures from object storage",
)
PAYLOAD_CHECKSUM_FAILURES = Counter(
    "ayul_payload_checksum_failures_total",
    "Total payload SHA-256 checksum mismatches",
)
PAYLOAD_VALIDATION_FAILURES = Counter(
    "ayul_payload_validation_failures_total",
    "Total payload schema/unit/value validation failures",
)
NORMALIZED_MEASUREMENTS_COUNTER = Counter(
    "ayul_normalized_measurements_total",
    "Total normalized measurements persisted",
)

SUPPORTED_SCHEMA_VERSIONS = frozenset({"1.0"})
SUPPORTED_UNITS = frozenset({"bpm", "mmHg", "C", "F", "percent", "kg", "cm", "mg/dL", "score"})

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
        "recover-stale-analysis-jobs-every-30s": {
            "task": "ayul.longitudinal.recover_stale_jobs",
            "schedule": 30.0,
        },
        "dispatch-due-analysis-jobs-every-5s": {
            "task": "ayul.longitudinal.dispatch_due_jobs",
            "schedule": float(settings.analysis_due_dispatch_interval_seconds),
        },
    },
)

_sync_engine = create_engine(settings.database_url_sync, pool_pre_ping=True)


def _extract_object_key(storage_uri: str, bucket: str) -> str:
    prefix = f"s3://{bucket}/"
    if storage_uri.startswith(prefix):
        return storage_uri[len(prefix) :]
    if storage_uri.startswith("s3://"):
        parts = storage_uri[len("s3://") :].split("/", 1)
        return parts[1] if len(parts) == 2 else parts[0]
    return storage_uri


def _normalize_unit(value: float, unit: str) -> tuple[float, str, str | None]:
    """Convert supported non-canonical units to canonical units.

    Currently converts Fahrenheit ('F') to Celsius ('C').
    Returns (canonical_value, canonical_unit, conversion_note).
    """
    if unit == "F":
        celsius = round((value - 32.0) * (5.0 / 9.0), 4)
        return celsius, "C", "F_to_C"
    return value, unit, None


def _parse_and_validate_measurements(raw_bytes: bytes) -> tuple[str, list[dict]]:
    data = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Scan payload must be a JSON object.")
    schema_version = str(data.get("schema_version", ""))
    if schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ValueError(
            f"Unsupported schema_version '{schema_version}'. "
            f"Supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
        )
    measurements = data.get("measurements", [])
    if not isinstance(measurements, list) or not measurements:
        raise ValueError("Scan payload must contain a non-empty 'measurements' list.")
    validated: list[dict] = []
    seen_metrics: set[str] = set()
    for item in measurements:
        if not isinstance(item, dict):
            raise ValueError("Each measurement entry must be a JSON object.")
        metric = item.get("metric")
        value = item.get("value")
        unit = item.get("unit")
        if not isinstance(metric, str) or not metric or len(metric) > 64:
            raise ValueError("Measurement 'metric' must be a non-empty string (<=64 chars).")
        if metric in seen_metrics:
            raise ValueError(f"Duplicate metric '{metric}' in scan payload.")
        seen_metrics.add(metric)
        if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(float(value)):
            raise ValueError(f"Measurement '{metric}' value must be a finite number.")
        if not isinstance(unit, str) or unit not in SUPPORTED_UNITS:
            raise ValueError(f"Unsupported unit '{unit}' for metric '{metric}'.")
        orig_val = float(value)
        canon_val, canon_unit, conversion = _normalize_unit(orig_val, unit)
        validated.append(
            {
                "metric": metric,
                "value": canon_val,
                "unit": canon_unit,
                "original_value": orig_val,
                "original_unit": unit,
                "conversion": conversion,
            }
        )
    return schema_version, validated


@celery_app.task(name="ayul.health.ping")
def ping() -> dict[str, str]:
    """Lightweight worker health task."""
    return {"status": "ok"}


@celery_app.task(name="ayul.outbox.dispatch_pending")
def dispatch_outbox() -> dict[str, int]:
    """Poll pending/expired-lease outbox events and publish to RabbitMQ."""
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    async def _run() -> dict[str, int]:
        cfg = get_settings()
        local_engine = create_async_engine(cfg.database_url, poolclass=NullPool)
        local_factory = async_sessionmaker(
            bind=local_engine, class_=AsyncSession, expire_on_commit=False
        )
        try:
            async with local_factory() as session:
                return await publish_pending_outbox_events(session=session, settings=cfg)
        finally:
            await local_engine.dispose()

    return asyncio.run(_run())


@celery_app.task(
    name="ayul.scans.process_claimed",
    bind=True,
    autoretry_for=(ObjectStorageError,),
    retry_backoff=True,
    max_retries=3,
)
def process_claimed_scan(self, scan_id: str, job_id: str, idempotency_key: str) -> dict[str, str]:
    """Idempotently validate stored payload, persist measurements, and trigger analysis.

    Does not fabricate clinical interpretations; records normalized baseline metadata only.
    """
    scan_uuid = uuid.UUID(scan_id)
    job_uuid = uuid.UUID(job_id)
    cfg = get_settings()
    normalized_count = 0
    owner_user_id: uuid.UUID | None = None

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

        owner_user_id = scan.user_id
        now = utc_now()
        job.status = JobStatus.RUNNING
        job.attempt_count += 1
        job.started_at = job.started_at or now
        session.flush()

        payload_meta = session.execute(
            select(ScanPayloadMetadata).where(ScanPayloadMetadata.scan_id == scan_uuid)
        ).scalar_one_or_none()

        if payload_meta is None:
            PAYLOAD_RETRIEVAL_FAILURES.inc()
            job.status = JobStatus.FAILED
            job.last_error = "Missing ScanPayloadMetadata; cannot process scan without durable payload."
            scan.status = ScanStatus.FAILED
            session.commit()
            return {"scan_id": scan_id, "job_id": job_id, "status": "missing_payload_metadata"}

        key = _extract_object_key(payload_meta.storage_uri, cfg.s3_bucket)
        storage = S3ObjectStorage(cfg)
        try:
            raw_bytes = asyncio.run(storage.get_object(key))
        except ObjectStorageError as exc:
            PAYLOAD_RETRIEVAL_FAILURES.inc()
            job.status = JobStatus.FAILED
            job.last_error = f"Object storage error: {exc}"[:1000]
            session.commit()
            raise

        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha != payload_meta.checksum_sha256:
            PAYLOAD_CHECKSUM_FAILURES.inc()
            job.status = JobStatus.FAILED
            job.last_error = "Payload SHA-256 checksum mismatch."
            scan.status = ScanStatus.FAILED
            session.commit()
            return {"scan_id": scan_id, "job_id": job_id, "status": "checksum_mismatch"}

        try:
            schema_version, measurements = _parse_and_validate_measurements(raw_bytes)
        except Exception as exc:
            PAYLOAD_VALIDATION_FAILURES.inc()
            job.status = JobStatus.FAILED
            job.last_error = f"Payload validation error: {exc}"[:1000]
            scan.status = ScanStatus.FAILED
            session.commit()
            return {"scan_id": scan_id, "job_id": job_id, "status": "validation_failed"}

        for m in measurements:
            existing_m = session.execute(
                select(NormalizedMeasurement).where(
                    NormalizedMeasurement.scan_id == scan_uuid,
                    NormalizedMeasurement.metric == m["metric"],
                )
            ).scalar_one_or_none()
            if existing_m is None:
                quality: dict[str, object] = {"checksum_verified": True}
                if m.get("conversion"):
                    quality["conversion"] = m["conversion"]
                session.add(
                    NormalizedMeasurement(
                        user_id=scan.user_id,
                        scan_id=scan_uuid,
                        metric=m["metric"],
                        value=m["value"],
                        canonical_unit=m["unit"],
                        original_value=m["original_value"],
                        original_unit=m["original_unit"],
                        captured_at=scan.captured_at,
                        received_at=scan.received_at,
                        source_schema_version=schema_version,
                        quality_metadata=quality,
                    )
                )
                normalized_count += 1
                NORMALIZED_MEASUREMENTS_COUNTER.inc()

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
                        "normalized_measurement_count": normalized_count,
                        "processor": "baseline_v2",
                    },
                    computed_at=now,
                )
            )

        scan.status = ScanStatus.PROCESSED
        job.status = JobStatus.COMPLETED
        job.completed_at = now
        job.last_error = None

        if normalized_count > 0:
            from ayul.infrastructure.models import AnalysisJob, OutboxEvent, OutboxStatus

            analysis_idem_key = f"analysis:scan:{scan_uuid}"
            existing_aj = session.execute(
                select(AnalysisJob).where(AnalysisJob.idempotency_key == analysis_idem_key)
            ).scalar_one_or_none()
            if existing_aj is None:
                aj_id = uuid.uuid4()
                session.add(
                    AnalysisJob(
                        id=aj_id,
                        user_id=scan.user_id,
                        trigger_scan_id=scan_uuid,
                        idempotency_key=analysis_idem_key,
                        status=JobStatus.PENDING,
                        attempt_count=0,
                        max_retries=5,
                        scheduled_at=now,
                    )
                )
                session.add(
                    OutboxEvent(
                        id=uuid.uuid4(),
                        aggregate_type="analysis_job",
                        aggregate_id=aj_id,
                        event_type="longitudinal.analysis.requested",
                        payload={
                            "analysis_job_id": str(aj_id),
                            "user_id": str(scan.user_id),
                            "trigger_scan_id": str(scan_uuid),
                            "idempotency_key": analysis_idem_key,
                        },
                        status=OutboxStatus.PENDING,
                        retry_count=0,
                        max_retries=5,
                    )
                )
                ANALYSIS_JOBS_CREATED.inc()

        session.commit()

    # Remove direct in-process call; analysis is now scheduled transactionally above via AnalysisJob + OutboxEvent.
    return {
        "scan_id": scan_id,
        "job_id": job_id,
        "idempotency_key": idempotency_key,
        "status": "completed",
    }


ANALYSIS_JOBS_CREATED = Counter(
    "ayul_analysis_jobs_created_total",
    "Total durable AnalysisJob rows created",
)
ANALYSIS_JOBS_COMPLETED = Counter(
    "ayul_analysis_jobs_completed_total",
    "Total AnalysisJob executions completed",
)
ANALYSIS_JOBS_FAILED = Counter(
    "ayul_analysis_jobs_failed_total",
    "Total AnalysisJob executions failed",
)
ANALYSIS_JOBS_RETRIED = Counter(
    "ayul_analysis_jobs_retried_total",
    "Total AnalysisJob retries scheduled",
)
ANALYSIS_JOB_CLAIMS = Counter(
    "ayul_analysis_job_claims_total",
    "Total AnalysisJob atomic lease claims acquired",
)
ANALYSIS_JOB_CLAIM_CONFLICTS = Counter(
    "ayul_analysis_job_claim_conflicts_total",
    "Total AnalysisJob claim attempts rejected due to existing owner/state",
)
ANALYSIS_JOB_RECOVERIES = Counter(
    "ayul_analysis_job_recoveries_total",
    "Total stale RUNNING AnalysisJobs returned to PENDING",
)
ANALYSIS_JOB_EXHAUSTIONS = Counter(
    "ayul_analysis_job_exhaustions_total",
    "Total stale RUNNING AnalysisJobs marked FAILED after max retries",
)
ANALYSIS_JOB_STALE_COMPLETION_REJECTIONS = Counter(
    "ayul_analysis_job_stale_completion_rejections_total",
    "Total completion attempts rejected due to superseded lease token",
)
ANALYSIS_JOB_TX_FAILURES = Counter(
    "ayul_analysis_job_transaction_failures_total",
    "Total AnalysisJob atomic transaction failures/rollbacks",
)
ANALYSIS_RETRY_EVENTS_CREATED = Counter(
    "ayul_analysis_retry_events_created_total",
    "Total durable retry OutboxEvents created for AnalysisJobs",
)
ANALYSIS_EVENT_IDENTITY_MISMATCHES = Counter(
    "ayul_analysis_event_identity_mismatches_total",
    "Total analysis events rejected due to mismatched job identity fields",
)
ANALYSIS_PERMANENT_FAILURES = Counter(
    "ayul_analysis_permanent_failures_total",
    "Total permanent AnalysisJob failures (not retried)",
)
ANALYSIS_TRANSIENT_FAILURES = Counter(
    "ayul_analysis_transient_failures_total",
    "Total transient AnalysisJob failures eligible for retry",
)


class PermanentAnalysisError(Exception):
    """Raised for non-retryable data-integrity or configuration failures."""


def _is_permanent_failure(exc: Exception) -> bool:
    return isinstance(exc, (PermanentAnalysisError, ValueError, KeyError, TypeError))


def _enqueue_analysis_retry_outbox(
    session: Session,
    *,
    job_id: uuid.UUID,
    user_id: uuid.UUID,
    trigger_scan_id: uuid.UUID | None,
    idempotency_key: str,
    attempt_count: int,
) -> None:
    """Insert a durable retry OutboxEvent inside the caller's transaction."""
    from ayul.infrastructure.models import OutboxEvent, OutboxStatus

    session.add(
        OutboxEvent(
            id=uuid.uuid4(),
            aggregate_type="analysis_job",
            aggregate_id=job_id,
            event_type="longitudinal.analysis.requested",
            payload={
                "analysis_job_id": str(job_id),
                "user_id": str(user_id),
                "trigger_scan_id": str(trigger_scan_id) if trigger_scan_id else None,
                "idempotency_key": idempotency_key,
                "retry_attempt": attempt_count,
            },
            status=OutboxStatus.PENDING,
            retry_count=0,
            max_retries=5,
        )
    )
    ANALYSIS_RETRY_EVENTS_CREATED.inc()


@celery_app.task(
    name="ayul.longitudinal.process_analysis",
    bind=True,
    max_retries=0,
)
def process_analysis(
    self,
    analysis_job_id: str,
    user_id: str,
    trigger_scan_id: str | None,
    idempotency_key: str,
) -> dict[str, str]:
    """Atomically claim and execute a durable longitudinal AnalysisJob.

    PostgreSQL AnalysisJob is the sole source of truth for state, identity, lease
    ownership, attempt counts, and completion. Analysis persistence and job completion
    commit together in a single database transaction fenced by lease_token.
    """
    from datetime import timedelta

    from sqlalchemy import func, update
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    from ayul.infrastructure.models import AnalysisJob

    job_uuid = uuid.UUID(analysis_job_id)
    user_uuid = uuid.UUID(user_id)
    trigger_uuid = uuid.UUID(trigger_scan_id) if trigger_scan_id else None
    lease_token = uuid.uuid4().hex
    now = utc_now()

    # 1. Verify event identity against authoritative AnalysisJob, then atomically claim
    with Session(_sync_engine) as session:
        existing_check = session.execute(
            select(AnalysisJob).where(AnalysisJob.id == job_uuid)
        ).scalar_one_or_none()
        if existing_check is None:
            ANALYSIS_JOB_CLAIM_CONFLICTS.inc()
            return {"analysis_job_id": analysis_job_id, "status": "job_not_found"}

        if (
            existing_check.user_id != user_uuid
            or existing_check.trigger_scan_id != trigger_uuid
            or existing_check.idempotency_key != idempotency_key
        ):
            ANALYSIS_EVENT_IDENTITY_MISMATCHES.inc()
            return {"analysis_job_id": analysis_job_id, "status": "event_identity_mismatch"}

        claimed = session.execute(
            update(AnalysisJob)
            .where(
                AnalysisJob.id == job_uuid,
                AnalysisJob.status == JobStatus.PENDING,
                AnalysisJob.scheduled_at <= now,
            )
            .values(
                status=JobStatus.RUNNING,
                attempt_count=AnalysisJob.attempt_count + 1,
                started_at=func.coalesce(AnalysisJob.started_at, now),
                locked_at=now,
                lease_token=lease_token,
                updated_at=now,
            )
            .returning(
                AnalysisJob.id,
                AnalysisJob.attempt_count,
                AnalysisJob.max_retries,
                AnalysisJob.started_at,
            )
        ).first()
        if claimed is not None:
            attempt_count = int(claimed.attempt_count)
            max_retries = int(claimed.max_retries)
            session.commit()
            ANALYSIS_JOB_CLAIMS.inc()
        else:
            session.rollback()
            existing = session.execute(
                select(AnalysisJob).where(AnalysisJob.id == job_uuid)
            ).scalar_one_or_none()
            ANALYSIS_JOB_CLAIM_CONFLICTS.inc()
            if existing is None:
                return {"analysis_job_id": analysis_job_id, "status": "job_not_found"}
            if existing.status == JobStatus.COMPLETED:
                return {
                    "analysis_job_id": analysis_job_id,
                    "analysis_id": str(existing.analysis_id) if existing.analysis_id else "",
                    "status": "already_completed",
                }
            if existing.status == JobStatus.RUNNING:
                return {"analysis_job_id": analysis_job_id, "status": "already_running"}
            if existing.status == JobStatus.PENDING and existing.scheduled_at > now:
                return {"analysis_job_id": analysis_job_id, "status": "not_yet_due"}
            return {"analysis_job_id": analysis_job_id, "status": "failed_terminal"}

    cfg = get_settings()

    # 2. Single atomic transaction: persist analysis/baselines/insights AND mark job COMPLETED
    async def _execute_and_complete_atomic() -> tuple[uuid.UUID | None, bool]:
        local_engine = create_async_engine(cfg.database_url, poolclass=NullPool)
        local_factory = async_sessionmaker(
            bind=local_engine, class_=AsyncSession, expire_on_commit=False
        )
        try:
            async with local_factory() as asession:
                analysis = await run_longitudinal_analysis_for_user(
                    session=asession,
                    user_id=user_uuid,
                    trigger_scan_id=trigger_uuid,
                    commit=False,
                )
                done_at = utc_now()
                res = await asession.execute(
                    update(AnalysisJob)
                    .where(
                        AnalysisJob.id == job_uuid,
                        AnalysisJob.status == JobStatus.RUNNING,
                        AnalysisJob.lease_token == lease_token,
                    )
                    .values(
                        analysis_id=analysis.id,
                        status=JobStatus.COMPLETED,
                        completed_at=done_at,
                        locked_at=None,
                        lease_token=None,
                        last_error=None,
                        updated_at=done_at,
                    )
                )
                if res.rowcount != 1:
                    await asession.rollback()
                    return None, False
                await asession.commit()
                return analysis.id, True
        finally:
            await local_engine.dispose()

    try:
        analysis_id, committed = asyncio.run(_execute_and_complete_atomic())
    except Exception as exc:
        ANALYSIS_JOB_TX_FAILURES.inc()
        permanent = _is_permanent_failure(exc)
        can_retry = (not permanent) and (attempt_count < max_retries)
        new_status = JobStatus.PENDING if can_retry else JobStatus.FAILED
        backoff_seconds = min((2**attempt_count) * 5, 300)
        fail_now = utc_now()

        with Session(_sync_engine) as session:
            upd = session.execute(
                update(AnalysisJob)
                .where(
                    AnalysisJob.id == job_uuid,
                    AnalysisJob.status == JobStatus.RUNNING,
                    AnalysisJob.lease_token == lease_token,
                )
                .values(
                    status=new_status,
                    locked_at=None,
                    lease_token=None,
                    scheduled_at=fail_now + timedelta(seconds=backoff_seconds) if can_retry else fail_now,
                    last_error=f"{type(exc).__name__}: {exc}"[:1000],
                    updated_at=fail_now,
                )
            )
            if upd.rowcount == 1 and can_retry:
                _enqueue_analysis_retry_outbox(
                    session,
                    job_id=job_uuid,
                    user_id=user_uuid,
                    trigger_scan_id=trigger_uuid,
                    idempotency_key=idempotency_key,
                    attempt_count=attempt_count,
                )
            session.commit()

        if permanent:
            ANALYSIS_PERMANENT_FAILURES.inc()
            ANALYSIS_JOBS_FAILED.inc()
        elif can_retry:
            ANALYSIS_TRANSIENT_FAILURES.inc()
            ANALYSIS_JOBS_RETRIED.inc()
        else:
            ANALYSIS_TRANSIENT_FAILURES.inc()
            ANALYSIS_JOBS_FAILED.inc()
        raise

    if not committed or analysis_id is None:
        ANALYSIS_JOB_STALE_COMPLETION_REJECTIONS.inc()
        return {"analysis_job_id": analysis_job_id, "status": "stale_lease_rejected"}

    ANALYSIS_JOBS_COMPLETED.inc()
    return {
        "analysis_job_id": analysis_job_id,
        "analysis_id": str(analysis_id),
        "idempotency_key": idempotency_key,
        "status": "completed",
    }


@celery_app.task(name="ayul.longitudinal.recover_stale_jobs")
def recover_stale_jobs(lease_timeout_seconds: int = 120) -> dict[str, int]:
    """Recover stale RUNNING AnalysisJobs, invalidate leases, and enqueue durable retry events."""
    from datetime import timedelta

    from ayul.infrastructure.models import AnalysisJob

    now = utc_now()
    cutoff = now - timedelta(seconds=lease_timeout_seconds)
    requeued = 0
    failed = 0

    with Session(_sync_engine) as session:
        stale = (
            session.execute(
                select(AnalysisJob)
                .where(
                    AnalysisJob.status == JobStatus.RUNNING,
                    AnalysisJob.locked_at < cutoff,
                )
                .with_for_update(skip_locked=True)
            )
            .scalars()
            .all()
        )
        for job in stale:
            job.locked_at = None
            job.lease_token = None
            job.updated_at = now
            if job.attempt_count >= job.max_retries:
                job.status = JobStatus.FAILED
                job.last_error = "Exceeded max retries after stale RUNNING lease timeout."
                ANALYSIS_JOB_EXHAUSTIONS.inc()
                ANALYSIS_JOBS_FAILED.inc()
                failed += 1
            else:
                job.status = JobStatus.PENDING
                job.scheduled_at = now
                _enqueue_analysis_retry_outbox(
                    session,
                    job_id=job.id,
                    user_id=job.user_id,
                    trigger_scan_id=job.trigger_scan_id,
                    idempotency_key=job.idempotency_key,
                    attempt_count=job.attempt_count,
                )
                ANALYSIS_JOB_RECOVERIES.inc()
                ANALYSIS_JOBS_RETRIED.inc()
                requeued += 1
        session.commit()

    return {"requeued": requeued, "failed": failed}


ANALYSIS_DUE_DISPATCHES = Counter(
    "ayul_analysis_due_dispatches_total",
    "Total due PENDING AnalysisJobs dispatched to outbox",
)
ANALYSIS_DUPLICATE_DISPATCH_SUPPRESSED = Counter(
    "ayul_analysis_duplicate_dispatch_suppressed_total",
    "Total duplicate due-job dispatches suppressed via dispatched_generation",
)


def compute_retry_backoff_seconds(attempt_count: int, cfg: object | None = None) -> int:
    """Compute bounded exponential retry delay from Settings."""
    s = cfg if cfg is not None else get_settings()
    base = int(getattr(s, "analysis_retry_base_delay_seconds", 5))
    cap = int(getattr(s, "analysis_retry_max_delay_seconds", 300))
    return min((2 ** max(attempt_count, 0)) * base, cap)


@celery_app.task(name="ayul.longitudinal.dispatch_due_jobs")
def dispatch_due_jobs(batch_size: int = 20) -> dict[str, int]:
    """Select due PENDING AnalysisJobs whose current execution_generation has not yet been dispatched.

    Setting dispatched_generation = execution_generation ensures that even after an
    OutboxEvent transitions from PENDING -> PUBLISHED, subsequent dispatcher runs will
    never create duplicate events for the same generation.
    """
    from sqlalchemy import or_

    from ayul.infrastructure.models import AnalysisJob

    now = utc_now()
    dispatched = 0

    with Session(_sync_engine) as session:
        due_jobs = (
            session.execute(
                select(AnalysisJob)
                .where(
                    AnalysisJob.status == JobStatus.PENDING,
                    AnalysisJob.scheduled_at <= now,
                    or_(
                        AnalysisJob.dispatched_generation.is_(None),
                        AnalysisJob.dispatched_generation < AnalysisJob.execution_generation,
                    ),
                )
                .order_by(AnalysisJob.scheduled_at.asc())
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
            .scalars()
            .all()
        )
        for job in due_jobs:
            job.dispatched_generation = job.execution_generation
            job.updated_at = now
            _enqueue_analysis_retry_outbox(
                session,
                job_id=job.id,
                user_id=job.user_id,
                trigger_scan_id=job.trigger_scan_id,
                idempotency_key=job.idempotency_key,
                attempt_count=job.execution_generation,
            )
            ANALYSIS_DUE_DISPATCHES.inc()
            dispatched += 1
        session.commit()

    return {"dispatched": dispatched}
