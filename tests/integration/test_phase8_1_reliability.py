"""Phase 8.1 tests: baseline leakage prevention, watermark sensitivity, concurrent versioning."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.domain.longitudinal import (
    Observation,
    compute_baseline,
    compute_data_watermark,
    detect_changes,
)
from ayul.domain.security import generate_api_key
from ayul.infrastructure.models import (
    Kiosk,
    LongitudinalAnalysis,
    NormalizedMeasurement,
    Scan,
    ScanStatus,
    User,
)
from ayul.services.longitudinal import run_longitudinal_analysis_for_user


def test_extreme_observation_cannot_contaminate_its_own_baseline() -> None:
    prior = [
        Observation(
            scan_id=f"s{i}",
            value=v,
            unit="bpm",
            captured_at=datetime(2026, i + 1, 10, 9, tzinfo=UTC),
            metric="heart_rate",
        )
        for i, v in enumerate([70.0, 71.0, 69.0])
    ]
    extreme = Observation(
        scan_id="s4",
        value=150.0,
        unit="bpm",
        captured_at=datetime(2026, 4, 10, 9, tzinfo=UTC),
        metric="heart_rate",
    )
    all_obs = prior + [extreme]
    combined_baseline = compute_baseline(all_obs)
    insights = detect_changes("heart_rate", all_obs, combined_baseline, analysis_version=1)

    assert len(insights) == 1
    # Evaluated against prior median (70.0), NOT contaminated by 150.0 (70.5)
    assert insights[0].baseline_value == 70.0
    assert insights[0].category == "significant_deviation"
    assert insights[0].severity == "high"


def test_watermark_sensitive_to_all_fields() -> None:
    base = Observation(
        scan_id="s1",
        value=70.0,
        unit="bpm",
        captured_at=datetime(2026, 1, 10, 9, tzinfo=UTC),
        metric="heart_rate",
        source_schema_version="1.0",
    )
    w_base = compute_data_watermark([base])
    assert w_base == compute_data_watermark([base])

    variants = [
        Observation("s2", 70.0, "bpm", base.captured_at, "heart_rate", "1.0"),
        Observation("s1", 70.5, "bpm", base.captured_at, "heart_rate", "1.0"),
        Observation("s1", 70.0, "percent", base.captured_at, "heart_rate", "1.0"),
        Observation("s1", 70.0, "bpm", datetime(2026, 1, 11, 9, tzinfo=UTC), "heart_rate", "1.0"),
        Observation("s1", 70.0, "bpm", base.captured_at, "spo2", "1.0"),
        Observation("s1", 70.0, "bpm", base.captured_at, "heart_rate", "2.0"),
    ]
    for v in variants:
        assert compute_data_watermark([v]) != w_base


@pytest.mark.asyncio
async def test_concurrent_analysis_versioning_is_serialized() -> None:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    _raw, prefix, key_hash = generate_api_key()
    now = datetime.now(UTC)

    async with factory() as session:
        user = User(external_id=f"usr-conc-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-C-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user, kiosk])
        await session.flush()
        scan = Scan(
            kiosk_id=kiosk.id,
            device_scan_id=f"dev-c-{uuid.uuid4().hex[:8]}",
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
        await session.commit()
        user_id = user.id

    async def _run_one() -> int:
        async with factory() as s:
            analysis = await run_longitudinal_analysis_for_user(session=s, user_id=user_id)
            return analysis.version

    versions = sorted(await asyncio.gather(_run_one(), _run_one(), _run_one()))
    assert versions == [1, 2, 3]

    async with factory() as session:
        db_versions = sorted(
            (
                await session.execute(
                    select(LongitudinalAnalysis.version).where(
                        LongitudinalAnalysis.user_id == user_id
                    )
                )
            )
            .scalars()
            .all()
        )
        assert db_versions == [1, 2, 3]

    await engine.dispose()
