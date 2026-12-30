"""Integration tests for Phase 8 late-arriving scans, versioning, and longitudinal API."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    Kiosk,
    NormalizedMeasurement,
    Scan,
    ScanStatus,
    User,
)
from ayul.services.longitudinal import run_longitudinal_analysis_for_user


def _make_session_factory() -> async_sessionmaker[AsyncSession]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


def _make_app(factory: async_sessionmaker[AsyncSession]):
    app = create_app()

    async def _override_db():
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    return app


async def _add_scan_measurement(
    factory: async_sessionmaker[AsyncSession],
    user_id: uuid.UUID,
    kiosk_id: uuid.UUID,
    metric: str,
    value: float,
    captured_at: datetime,
) -> uuid.UUID:
    now = datetime.now(UTC)
    async with factory() as session:
        scan = Scan(
            kiosk_id=kiosk_id,
            device_scan_id=f"dev-{uuid.uuid4().hex[:8]}",
            user_id=user_id,
            status=ScanStatus.PROCESSED,
            payload_schema_version="1.0",
            captured_at=captured_at,
            received_at=now,
        )
        session.add(scan)
        await session.flush()
        session.add(
            NormalizedMeasurement(
                user_id=user_id,
                scan_id=scan.id,
                metric=metric,
                value=value,
                canonical_unit="bpm",
                original_value=value,
                original_unit="bpm",
                captured_at=captured_at,
                received_at=now,
                source_schema_version="1.0",
            )
        )
        await session.commit()
        return scan.id


@pytest.mark.asyncio
async def test_late_arriving_scan_creates_new_version_and_preserves_history() -> None:
    factory = _make_session_factory()
    app = _make_app(factory)
    _raw_key, prefix, key_hash = generate_api_key()

    async with factory() as session:
        user1 = User(external_id=f"usr-l1-{uuid.uuid4().hex[:8]}", is_active=True)
        user2 = User(external_id=f"usr-l2-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-L-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user1, user2, kiosk])
        await session.commit()
        u1_id, u2_id, k_id = user1.id, user2.id, kiosk.id

    # Jan, Feb, Apr scans arrive first
    await _add_scan_measurement(factory, u1_id, k_id, "heart_rate", 70.0, datetime(2026, 1, 10, 9, tzinfo=UTC))
    await _add_scan_measurement(factory, u1_id, k_id, "heart_rate", 71.0, datetime(2026, 2, 10, 9, tzinfo=UTC))
    s_apr = await _add_scan_measurement(factory, u1_id, k_id, "heart_rate", 72.0, datetime(2026, 4, 10, 9, tzinfo=UTC))

    async with factory() as session:
        v1 = await run_longitudinal_analysis_for_user(
            session=session, user_id=u1_id, trigger_scan_id=s_apr
        )
    assert v1.version == 1
    assert v1.trigger_reason == "new_scan"

    # March scan arrives LATE
    s_mar = await _add_scan_measurement(factory, u1_id, k_id, "heart_rate", 69.0, datetime(2026, 3, 10, 9, tzinfo=UTC))
    async with factory() as session:
        v2 = await run_longitudinal_analysis_for_user(
            session=session, user_id=u1_id, trigger_scan_id=s_mar
        )
    assert v2.version == 2
    assert v2.trigger_reason == "late_arriving_scan"
    assert v2.data_watermark != v1.data_watermark

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        h1 = {"X-Dev-User-ID": str(u1_id)}
        h2 = {"X-Dev-User-ID": str(u2_id)}

        ov = await client.get("/api/v1/longitudinal/overview", headers=h1)
        assert ov.status_code == 200
        assert ov.json()["latest_analysis_version"] == 2
        assert ov.json()["trigger_reason"] == "late_arriving_scan"

        meas = await client.get("/api/v1/longitudinal/measurements?metric=heart_rate", headers=h1)
        assert meas.status_code == 200
        assert len(meas.json()["items"]) == 4

        bases = await client.get("/api/v1/longitudinal/baselines?metric=heart_rate", headers=h1)
        assert bases.status_code == 200
        assert len(bases.json()["items"]) == 2

        ins = await client.get("/api/v1/longitudinal/insights?metric=heart_rate", headers=h1)
        assert ins.status_code == 200
        assert len(ins.json()["items"]) >= 2

        analyses = await client.get("/api/v1/longitudinal/analyses", headers=h1)
        assert analyses.status_code == 200
        assert [a["version"] for a in analyses.json()["items"]] == [2, 1]

        # Tenant isolation: user2 cannot inspect user1's analysis
        denied = await client.get(f"/api/v1/longitudinal/analyses/{v1.id}", headers=h2)
        assert denied.status_code == 403
        u2_meas = await client.get("/api/v1/longitudinal/measurements", headers=h2)
        assert u2_meas.status_code == 200
        assert u2_meas.json()["items"] == []
