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
        session.commit()

    # Trigger versioned longitudinal analysis when measurements were persisted
    if normalized_count > 0 and owner_user_id is not None:
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
        from sqlalchemy.pool import NullPool

        async def _analyze() -> None:
            local_engine = create_async_engine(cfg.database_url, poolclass=NullPool)
            local_factory = async_sessionmaker(
                bind=local_engine, class_=AsyncSession, expire_on_commit=False
            )
            try:
                async with local_factory() as asession:
                    await run_longitudinal_analysis_for_user(
                        session=asession,
                        user_id=owner_user_id,
                        trigger_scan_id=scan_uuid,
                    )
            finally:
                await local_engine.dispose()

        asyncio.run(_analyze())

    return {
        "scan_id": scan_id,
        "job_id": job_id,
        "idempotency_key": idempotency_key,
        "status": "completed",
    }
