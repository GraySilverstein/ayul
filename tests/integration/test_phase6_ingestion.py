"""Integration and concurrency tests for Phase 6 kiosk auth and scan ingestion."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.api.scans import get_object_storage
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key, hash_secret
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import ClaimStatus, Kiosk, Scan, ScanClaim
from ayul.infrastructure.storage import ObjectStorageError


class InMemoryStorage:
    def __init__(self, fail: bool = False) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail = fail

    async def put_object(
        self, key: str, data: bytes, content_type: str, expected_sha256: str
    ) -> str:
        if self.fail:
            raise ObjectStorageError("Simulated storage outage")
        self.objects[key] = data
        return f"s3://test-bucket/{key}"

    async def get_object(self, key: str) -> bytes:
        return self.objects[key]

    async def delete_object(self, key: str) -> None:
        self.objects.pop(key, None)


def _make_session_factory() -> async_sessionmaker[AsyncSession]:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    return async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


async def _seed_kiosk(
    factory: async_sessionmaker[AsyncSession], *, active: bool = True, revoked: bool = False
) -> tuple[Kiosk, str]:
    raw_key, prefix, key_hash = generate_api_key()
    kiosk = Kiosk(
        kiosk_code=f"KSK-{uuid.uuid4().hex[:8]}",
        location_label="Test Clinic",
        api_key_prefix=prefix,
        api_key_hash=key_hash,
        is_active=active,
        revoked_at=datetime.now(UTC) if revoked else None,
    )
    async with factory() as session:
        session.add(kiosk)
        await session.commit()
        await session.refresh(kiosk)
    return kiosk, raw_key


def _payload(device_scan_id: str, value: float = 72.0) -> dict:
    return {
        "schema_version": "1.0",
        "device_scan_id": device_scan_id,
        "captured_at": datetime.now(UTC).isoformat(),
        "measurements": [{"metric": "heart_rate", "value": value, "unit": "bpm"}],
    }


def _make_app(factory: async_sessionmaker[AsyncSession], storage: InMemoryStorage):
    app = create_app()

    async def _override_db():
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    app.dependency_overrides[get_object_storage] = lambda: storage
    return app


@pytest.mark.asyncio
async def test_kiosk_auth_missing_and_invalid_and_revoked() -> None:
    factory = _make_session_factory()
    storage = InMemoryStorage()
    app = _make_app(factory, storage)
    kiosk, _raw_key = await _seed_kiosk(factory, active=False, revoked=True)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Missing credentials -> 401
        r1 = await client.post("/api/v1/kiosks/scans", json=_payload("d1"))
        assert r1.status_code == 401

        # Invalid credentials -> 401
        r2 = await client.post(
            "/api/v1/kiosks/scans",
            headers={"X-Kiosk-Code": kiosk.kiosk_code, "X-Kiosk-API-Key": "wrong"},
            json=_payload("d2"),
        )
        assert r2.status_code == 401

        # Revoked kiosk -> 403
        r3 = await client.post(
            "/api/v1/kiosks/scans",
            headers={"X-Kiosk-Code": kiosk.kiosk_code, "X-Kiosk-API-Key": _raw_key},
            json=_payload("d3"),
        )
        assert r3.status_code == 403


@pytest.mark.asyncio
async def test_scan_upload_duplicate_conflict_and_qr_hash() -> None:
    factory = _make_session_factory()
    storage = InMemoryStorage()
    app = _make_app(factory, storage)
    kiosk, raw_key = await _seed_kiosk(factory)
    headers = {"X-Kiosk-Code": kiosk.kiosk_code, "X-Kiosk-API-Key": raw_key}
    body = _payload("dev-idem-1", value=75.0)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # First upload -> 201 Created with raw qr_token
        r1 = await client.post("/api/v1/kiosks/scans", headers=headers, json=body)
        assert r1.status_code == 201
        data1 = r1.json()
        assert data1["status"] == "pending"
        assert data1["qr_token"] is not None
        expires_at = datetime.fromisoformat(data1["expires_at"])
        delta = expires_at - datetime.now(UTC)
        assert timedelta(seconds=90) < delta <= timedelta(seconds=125)

        # Verify only SHA-256 hash stored in DB
        async with factory() as session:
            claim = (
                await session.execute(
                    select(ScanClaim).where(ScanClaim.scan_id == uuid.UUID(data1["scan_id"]))
                )
            ).scalar_one()
            assert claim.token_hash == hash_secret(data1["qr_token"])
            assert claim.status == ClaimStatus.PENDING

        # Duplicate identical upload -> 200 OK with original scan_id
        r2 = await client.post("/api/v1/kiosks/scans", headers=headers, json=body)
        assert r2.status_code == 200
        assert r2.json()["scan_id"] == data1["scan_id"]

        # Conflicting duplicate upload -> 409 Conflict
        conflict_body = {**body, "measurements": [{"metric": "heart_rate", "value": 99.0, "unit": "bpm"}]}
        r3 = await client.post("/api/v1/kiosks/scans", headers=headers, json=conflict_body)
        assert r3.status_code == 409


@pytest.mark.asyncio
async def test_object_storage_failure_returns_503() -> None:
    factory = _make_session_factory()
    storage = InMemoryStorage(fail=True)
    app = _make_app(factory, storage)
    kiosk, raw_key = await _seed_kiosk(factory)
    headers = {"X-Kiosk-Code": kiosk.kiosk_code, "X-Kiosk-API-Key": raw_key}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/v1/kiosks/scans", headers=headers, json=_payload("dev-storage-fail")
        )
    assert resp.status_code == 503


@pytest.mark.asyncio
async def test_concurrent_duplicate_uploads_create_single_scan() -> None:
    factory = _make_session_factory()
    storage = InMemoryStorage()
    app = _make_app(factory, storage)
    kiosk, raw_key = await _seed_kiosk(factory)
    headers = {"X-Kiosk-Code": kiosk.kiosk_code, "X-Kiosk-API-Key": raw_key}
    body = _payload("dev-concurrent-1", value=80.0)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        responses = await asyncio.gather(
            *[client.post("/api/v1/kiosks/scans", headers=headers, json=body) for _ in range(5)]
        )

    statuses = [r.status_code for r in responses]
    assert all(s in (200, 201) for s in statuses), f"Unexpected statuses: {statuses}"
    scan_ids = {r.json()["scan_id"] for r in responses}
    assert len(scan_ids) == 1

    async with factory() as session:
        scan_count = (
            await session.execute(
                select(func.count(Scan.id)).where(
                    Scan.kiosk_id == kiosk.id,
                    Scan.device_scan_id == "dev-concurrent-1",
                )
            )
        ).scalar_one()
        assert scan_count == 1
