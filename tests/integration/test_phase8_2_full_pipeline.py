"""Phase 8.2 genuine end-to-end test using real LocalStack S3, Postgres, RabbitMQ, Beat, Consumer, Worker."""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key
from ayul.infrastructure.models import (
    Kiosk,
    LongitudinalAnalysis,
    LongitudinalInsight,
    NormalizedMeasurement,
    Scan,
    ScanStatus,
    User,
)
from ayul.infrastructure.storage import S3ObjectStorage


@pytest.mark.asyncio
async def test_s3_object_storage_roundtrip() -> None:
    settings = get_settings()
    storage = S3ObjectStorage(settings)
    key = f"tests/{uuid.uuid4().hex}.json"
    data = b'{"test":true}'
    sha = hashlib.sha256(data).hexdigest()

    uri = await storage.put_object(key, data, "application/json", sha)
    assert uri.startswith(f"s3://{settings.s3_bucket}/")
    fetched = await storage.get_object(key)
    assert fetched == data
    await storage.delete_object(key)


@pytest.mark.asyncio
async def test_real_ingest_to_longitudinal_insight_e2e() -> None:
    """Ingest via HTTP -> LocalStack S3 -> Claim -> Beat -> Outbox -> RabbitMQ -> Consumer -> Worker -> Longitudinal Analysis."""
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

    raw_key, prefix, key_hash = generate_api_key()
    kiosk_code = f"KSK-82-{uuid.uuid4().hex[:6]}"
    async with factory() as session:
        user = User(external_id=f"usr-82-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=kiosk_code,
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user, kiosk])
        await session.commit()
        user_id = user.id

    async with httpx.AsyncClient(base_url="http://localhost:8000", timeout=15.0) as client:
        # 1. Ingest real scan through HTTP API (uploads payload to LocalStack S3)
        ingest_resp = await client.post(
            "/api/v1/kiosks/scans",
            headers={"X-Kiosk-Code": kiosk_code, "X-Kiosk-API-Key": raw_key},
            json={
                "schema_version": "1.0",
                "device_scan_id": f"dev-82-{uuid.uuid4().hex[:8]}",
                "captured_at": datetime.now(UTC).isoformat(),
                "measurements": [{"metric": "heart_rate", "value": 74.0, "unit": "bpm"}],
            },
        )
        assert ingest_resp.status_code == 201, ingest_resp.text
        ingest_data = ingest_resp.json()
        scan_id = uuid.UUID(ingest_data["scan_id"])
        qr_token = ingest_data["qr_token"]

        # 2. Claim scan through HTTP API
        claim_resp = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user_id)},
            json={"qr_token": qr_token},
        )
        assert claim_resp.status_code == 200, claim_resp.text

        # 3. Wait for automatic Beat -> Outbox -> RabbitMQ -> Consumer -> Worker -> Analysis
        processed = False
        for _ in range(30):
            await asyncio.sleep(1.0)
            async with factory() as session:
                db_scan = (await session.execute(select(Scan).where(Scan.id == scan_id))).scalar_one()
                analysis = (
                    await session.execute(
                        select(LongitudinalAnalysis).where(LongitudinalAnalysis.user_id == user_id)
                    )
                ).scalar_one_or_none()
                if db_scan.status == ScanStatus.PROCESSED and analysis is not None:
                    processed = True
                    break

        assert processed, "Real E2E pipeline did not produce a longitudinal analysis within 30s."

        # 4. Assert persisted normalized measurement & insight
        async with factory() as session:
            meas = (
                await session.execute(
                    select(NormalizedMeasurement).where(NormalizedMeasurement.scan_id == scan_id)
                )
            ).scalar_one()
            assert meas.metric == "heart_rate"
            assert meas.value == 74.0
            assert meas.canonical_unit == "bpm"

            insight = (
                await session.execute(
                    select(LongitudinalInsight).where(LongitudinalInsight.user_id == user_id)
                )
            ).scalar_one()
            assert insight.metric == "heart_rate"

        # 5. Retrieve longitudinal overview through authenticated API
        ov = await client.get(
            "/api/v1/longitudinal/overview",
            headers={"X-Dev-User-ID": str(user_id)},
        )
        assert ov.status_code == 200
        assert ov.json()["latest_analysis_version"] == 1
        assert "heart_rate" in ov.json()["available_metrics"]

    await engine.dispose()
