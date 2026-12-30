"""Phase 7.2 end-to-end tests: Beat -> Outbox -> RabbitMQ -> Consumer -> Worker -> DB."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta

import aio_pika
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ayul.api.main import create_app
from ayul.core.config import get_settings
from ayul.domain.security import generate_api_key, generate_qr_token
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    ClaimStatus,
    JobStatus,
    Kiosk,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
    Scan,
    ScanClaim,
    ScanResult,
    ScanStatus,
    User,
)
from ayul.workers.event_consumer import DLQ_QUEUE_NAME, parse_event_message
from ayul.workers.outbox_publisher import OUTBOX_QUEUE_NAME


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


def test_event_envelope_validation() -> None:
    valid = json.dumps(
        {
            "event_id": str(uuid.uuid4()),
            "event_type": "scan.claimed",
            "aggregate_type": "scan",
            "aggregate_id": str(uuid.uuid4()),
            "payload": {
                "scan_id": str(uuid.uuid4()),
                "job_id": str(uuid.uuid4()),
                "idempotency_key": "scan_claim:test",
            },
        }
    ).encode("utf-8")
    env = parse_event_message(valid)
    assert env.event_type == "scan.claimed"

    with pytest.raises(Exception):
        parse_event_message(b'{"not": "valid"}')


@pytest.mark.asyncio
async def test_automatic_end_to_end_pipeline() -> None:
    """Claim a scan and verify Beat -> Outbox -> RabbitMQ -> Consumer -> Worker completes it."""
    factory = _make_session_factory()
    app = _make_app(factory)

    _raw_key, prefix, key_hash = generate_api_key()
    raw_token, token_hash = generate_qr_token()
    now = datetime.now(UTC)

    async with factory() as session:
        user = User(external_id=f"usr-e2e-{uuid.uuid4().hex[:8]}", is_active=True)
        kiosk = Kiosk(
            kiosk_code=f"KSK-E2E-{uuid.uuid4().hex[:6]}",
            api_key_prefix=prefix,
            api_key_hash=key_hash,
            is_active=True,
        )
        session.add_all([user, kiosk])
        await session.flush()

        import hashlib
        from ayul.infrastructure.models import ScanPayloadMetadata
        from ayul.infrastructure.storage import S3ObjectStorage

        raw_bytes = b'{"schema_version":"1.0","measurements":[{"metric":"heart_rate","value":72,"unit":"bpm"}]}'
        sha = hashlib.sha256(raw_bytes).hexdigest()
        s3_key = f"tests/72-{uuid.uuid4().hex}.json"
        storage_uri = await S3ObjectStorage(get_settings()).put_object(
            s3_key, raw_bytes, "application/json", sha
        )

        scan = Scan(
            kiosk_id=kiosk.id,
            device_scan_id=f"dev-e2e-{uuid.uuid4().hex[:8]}",
            status=ScanStatus.RECEIVED,
            payload_schema_version="1.0",
            payload_checksum_sha256=sha,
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
                checksum_sha256=sha,
            )
        )

        claim = ScanClaim(
            scan_id=scan.id,
            token_hash=token_hash,
            status=ClaimStatus.PENDING,
            expires_at=now + timedelta(seconds=120),
        )
        session.add(claim)
        await session.commit()
        user_id = user.id
        scan_id = scan.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        claim_resp = await client.post(
            "/api/v1/scans/claim",
            headers={"X-Dev-User-ID": str(user_id)},
            json={"qr_token": raw_token},
        )
        assert claim_resp.status_code == 200

        # Poll for automatic Beat -> Outbox -> RabbitMQ -> Consumer -> Worker completion
        completed = False
        for _ in range(30):
            await asyncio.sleep(1.0)
            async with factory() as session:
                db_scan = (await session.execute(select(Scan).where(Scan.id == scan_id))).scalar_one()
                if db_scan.status == ScanStatus.PROCESSED:
                    completed = True
                    break

        assert completed, "Automatic pipeline did not process the claimed scan within 30s."

        async with factory() as session:
            job = (
                await session.execute(select(ProcessingJob).where(ProcessingJob.scan_id == scan_id))
            ).scalar_one()
            ev = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.aggregate_id == scan_id)
                )
            ).scalar_one()
            res = (
                await session.execute(select(ScanResult).where(ScanResult.scan_id == scan_id))
            ).scalar_one()
            assert job.status == JobStatus.COMPLETED
            assert ev.status == OutboxStatus.PUBLISHED
            assert res.version == 1

        results_resp = await client.get(
            f"/api/v1/scans/{scan_id}/results",
            headers={"X-Dev-User-ID": str(user_id)},
        )
        assert results_resp.status_code == 200
        assert len(results_resp.json()["results"]) == 1


@pytest.mark.asyncio
async def test_malformed_event_routed_to_dlq() -> None:
    """Publish a malformed message to ayul.scan.events and verify consumer routes it to DLQ."""
    settings = get_settings()
    conn = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with conn:
        channel = await conn.channel()
        await channel.declare_queue(DLQ_QUEUE_NAME, durable=True)
        await channel.declare_queue(OUTBOX_QUEUE_NAME, durable=True)

        bad_payload = b'{"bad":"event","id":"' + uuid.uuid4().hex.encode() + b'"}'
        await channel.default_exchange.publish(
            aio_pika.Message(body=bad_payload, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
            routing_key=OUTBOX_QUEUE_NAME,
        )

        # Wait briefly for the live consumer to move it to DLQ
        found = False
        for _ in range(15):
            await asyncio.sleep(0.5)
            dlq = await channel.declare_queue(DLQ_QUEUE_NAME, durable=True)
            msg = await dlq.get(fail=False)
            if msg is not None:
                if msg.body == bad_payload:
                    found = True
                await msg.ack()
                if found:
                    break
        assert found, "Malformed message was not routed to DLQ by the live consumer."
