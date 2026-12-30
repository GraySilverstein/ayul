"""Phase 8.3.1 integration tests: provenance, fail-closed metadata, checksum mismatch, and baseline provenance."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key
from ayul.infrastructure.models import (
    JobStatus,
    Kiosk,
    LongitudinalInsight,
    NormalizedMeasurement,
    PersonalBaseline,
    ProcessingJob,
    Scan,
    ScanPayloadMetadata,
    ScanResult,
    ScanStatus,
    User,
)
from ayul.infrastructure.storage import S3ObjectStorage
from ayul.services.longitudinal import run_longitudinal_analysis_for_user
from ayul.workers.celery_app import (
    PAYLOAD_CHECKSUM_FAILURES,
    PAYLOAD_RETRIEVAL_FAILURES,
    process_claimed_scan,
)


def _make_session_factory() -> tuple[object, async_sessionmaker[AsyncSession]]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


async def _seed_user_kiosk(factory: async_sessionmaker[AsyncSession]) -> tuple[uuid.UUID, uuid.UUID]:
    _raw, prefix, key_hash = generate_api_key()
    async with factory() as session:
        user = User(external_id=f"usr-831-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-831-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user, kiosk])
        await session.commit()
        return user.id, kiosk.id


@pytest.mark.asyncio
async def test_missing_payload_metadata_fails_closed() -> None:
    engine, factory = _make_session_factory()
    user_id, kiosk_id = await _seed_user_kiosk(factory)
    now = datetime.now(UTC)

    async with factory() as session:
        scan = Scan(
            kiosk_id=kiosk_id,
            device_scan_id=f"dev-miss-{uuid.uuid4().hex[:8]}",
            user_id=user_id,
            status=ScanStatus.CLAIMED,
            payload_schema_version="1.0",
            captured_at=now,
            received_at=now,
        )
        session.add(scan)
        await session.flush()
        job = ProcessingJob(
            scan_id=scan.id,
            job_type="scan.claimed.process",
            idempotency_key=f"scan_claim:{scan.id}",
            status=JobStatus.PENDING,
            attempt_count=0,
            scheduled_at=now,
        )
        session.add(job)
        await session.commit()
        scan_id, job_id, idem = scan.id, job.id, job.idempotency_key

    before = PAYLOAD_RETRIEVAL_FAILURES._value.get()
    res = process_claimed_scan(str(scan_id), str(job_id), idem)
    assert res["status"] == "missing_payload_metadata"
    assert PAYLOAD_RETRIEVAL_FAILURES._value.get() == before + 1

    async with factory() as session:
        db_job = (await session.execute(select(ProcessingJob).where(ProcessingJob.id == job_id))).scalar_one()
        db_scan = (await session.execute(select(Scan).where(Scan.id == scan_id))).scalar_one()
        db_res = (await session.execute(select(ScanResult).where(ScanResult.scan_id == scan_id))).scalar_one_or_none()
        assert db_job.status == JobStatus.FAILED
        assert db_scan.status == ScanStatus.FAILED
        assert db_res is None
    await engine.dispose()


@pytest.mark.asyncio
async def test_persisted_fahrenheit_to_celsius_provenance() -> None:
    settings = get_settings()
    engine, factory = _make_session_factory()
    user_id, kiosk_id = await _seed_user_kiosk(factory)
    storage = S3ObjectStorage(settings)
    now = datetime.now(UTC)

    payload = {
        "schema_version": "1.0",
        "device_scan_id": f"dev-f-{uuid.uuid4().hex[:8]}",
        "captured_at": now.isoformat(),
        "measurements": [{"metric": "body_temp", "value": 98.6, "unit": "F"}],
    }
    raw_bytes = json.dumps(payload).encode("utf-8")
    checksum = hashlib.sha256(raw_bytes).hexdigest()
    key = f"tests/831-{uuid.uuid4().hex}.json"
    storage_uri = await storage.put_object(key, raw_bytes, "application/json", checksum)

    async with factory() as session:
        scan = Scan(
            kiosk_id=kiosk_id,
            device_scan_id=payload["device_scan_id"],
            user_id=user_id,
            status=ScanStatus.CLAIMED,
            payload_schema_version="1.0",
            payload_checksum_sha256=checksum,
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
                checksum_sha256=checksum,
            )
        )
        job = ProcessingJob(
            scan_id=scan.id,
            job_type="scan.claimed.process",
            idempotency_key=f"scan_claim:{scan.id}",
            status=JobStatus.PENDING,
            attempt_count=0,
            scheduled_at=now,
        )
        session.add(job)
        await session.commit()
        scan_id, job_id, idem = scan.id, job.id, job.idempotency_key

    res = await asyncio.to_thread(process_claimed_scan, str(scan_id), str(job_id), idem)
    assert res["status"] == "completed"

    async with factory() as session:
        meas = (
            await session.execute(
                select(NormalizedMeasurement).where(NormalizedMeasurement.scan_id == scan_id)
            )
        ).scalar_one()
        assert meas.value == 37.0
        assert meas.canonical_unit == "C"
        assert meas.original_value == 98.6
        assert meas.original_unit == "F"
        assert meas.quality_metadata.get("conversion") == "F_to_C"
        assert meas.quality_metadata.get("checksum_verified") is True

    await storage.delete_object(key)
    await engine.dispose()


@pytest.mark.asyncio
async def test_checksum_mismatch_fails_closed_and_increments_metric() -> None:
    settings = get_settings()
    engine, factory = _make_session_factory()
    user_id, kiosk_id = await _seed_user_kiosk(factory)
    storage = S3ObjectStorage(settings)
    now = datetime.now(UTC)

    raw_bytes = b'{"schema_version":"1.0","measurements":[{"metric":"heart_rate","value":72,"unit":"bpm"}]}'
    real_sha = hashlib.sha256(raw_bytes).hexdigest()
    key = f"tests/831-badsha-{uuid.uuid4().hex}.json"
    storage_uri = await storage.put_object(key, raw_bytes, "application/json", real_sha)

    async with factory() as session:
        scan = Scan(
            kiosk_id=kiosk_id,
            device_scan_id=f"dev-sha-{uuid.uuid4().hex[:8]}",
            user_id=user_id,
            status=ScanStatus.CLAIMED,
            payload_schema_version="1.0",
            payload_checksum_sha256="0" * 64,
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
                checksum_sha256="0" * 64,
            )
        )
        job = ProcessingJob(
            scan_id=scan.id,
            job_type="scan.claimed.process",
            idempotency_key=f"scan_claim:{scan.id}",
            status=JobStatus.PENDING,
            attempt_count=0,
            scheduled_at=now,
        )
        session.add(job)
        await session.commit()
        scan_id, job_id, idem = scan.id, job.id, job.idempotency_key

    before = PAYLOAD_CHECKSUM_FAILURES._value.get()
    res = await asyncio.to_thread(process_claimed_scan, str(scan_id), str(job_id), idem)
    assert res["status"] == "checksum_mismatch"
    assert PAYLOAD_CHECKSUM_FAILURES._value.get() == before + 1

    async with factory() as session:
        db_job = (await session.execute(select(ProcessingJob).where(ProcessingJob.id == job_id))).scalar_one()
        db_scan = (await session.execute(select(Scan).where(Scan.id == scan_id))).scalar_one()
        assert db_job.status == JobStatus.FAILED
        assert db_scan.status == ScanStatus.FAILED

    await storage.delete_object(key)
    await engine.dispose()


@pytest.mark.asyncio
async def test_persisted_baseline_matches_insight_prior_only_value() -> None:
    engine, factory = _make_session_factory()
    user_id, kiosk_id = await _seed_user_kiosk(factory)
    values = [70.0, 71.0, 69.0, 150.0]

    async with factory() as session:
        for i, val in enumerate(values):
            ts = datetime(2026, i + 1, 10, 9, tzinfo=UTC)
            scan = Scan(
                kiosk_id=kiosk_id,
                device_scan_id=f"dev-bp-{i}-{uuid.uuid4().hex[:6]}",
                user_id=user_id,
                status=ScanStatus.PROCESSED,
                payload_schema_version="1.0",
                captured_at=ts,
                received_at=ts,
            )
            session.add(scan)
            await session.flush()
            session.add(
                NormalizedMeasurement(
                    user_id=user_id,
                    scan_id=scan.id,
                    metric="heart_rate",
                    value=val,
                    canonical_unit="bpm",
                    original_value=val,
                    original_unit="bpm",
                    captured_at=ts,
                    received_at=ts,
                    source_schema_version="1.0",
                )
            )
        await session.commit()

    async with factory() as session:
        analysis = await run_longitudinal_analysis_for_user(session=session, user_id=user_id)
        b_ver = analysis.baseline_versions["heart_rate"]
        baseline = (
            await session.execute(
                select(PersonalBaseline).where(
                    PersonalBaseline.user_id == user_id,
                    PersonalBaseline.metric == "heart_rate",
                    PersonalBaseline.version == b_ver,
                )
            )
        ).scalar_one()
        insight = (
            await session.execute(
                select(LongitudinalInsight).where(LongitudinalInsight.analysis_id == analysis.id)
            )
        ).scalar_one()
        assert baseline.baseline_value == 70.0
        assert baseline.sample_count == 3
        assert insight.baseline_value == baseline.baseline_value
        assert insight.category == "significant_deviation"
    await engine.dispose()
