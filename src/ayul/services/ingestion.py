"""Scan ingestion service with idempotency, object storage persistence, and QR claim issuance."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.core.config import get_settings
from ayul.domain.security import canonical_json_bytes, generate_qr_token, sha256_bytes
from ayul.infrastructure.database import utc_now
from ayul.infrastructure.models import (
    ClaimStatus,
    Kiosk,
    Scan,
    ScanClaim,
    ScanPayloadMetadata,
    ScanStatus,
)
from ayul.infrastructure.storage import ObjectStorage, ObjectStorageError


class ScanConflictError(Exception):
    """Raised when a duplicate (kiosk_id, device_scan_id) has a different payload checksum."""


class IngestionPersistenceError(Exception):
    """Raised when durable persistence (object storage or PostgreSQL) fails."""


@dataclass(frozen=True)
class IngestionResult:
    scan_id: uuid.UUID
    status: str
    qr_token: str | None
    expires_at: datetime | None
    is_duplicate: bool


async def ingest_scan(
    *,
    session: AsyncSession,
    storage: ObjectStorage,
    kiosk: Kiosk,
    device_scan_id: str,
    schema_version: str,
    captured_at: datetime,
    payload: dict[str, Any],
) -> IngestionResult:
    """Persist a kiosk scan durably and generate a one-time QR claim token."""
    kiosk_id = kiosk.id
    kiosk_code = kiosk.kiosk_code
    raw_bytes = canonical_json_bytes(payload)
    checksum = sha256_bytes(raw_bytes)

    # Fast-path idempotency check
    existing = await _get_existing_scan(session, kiosk_id, device_scan_id)
    if existing is not None:
        return _resolve_duplicate(existing, checksum)

    settings = get_settings()
    scan_id = uuid.uuid4()
    received_at = utc_now()
    expires_at = received_at + timedelta(seconds=settings.qr_token_ttl_seconds)
    object_key = f"kiosks/{kiosk_code}/{scan_id}.json"

    try:
        storage_uri = await storage.put_object(
            key=object_key,
            data=raw_bytes,
            content_type="application/json",
            expected_sha256=checksum,
        )
    except ObjectStorageError as exc:
        raise IngestionPersistenceError(f"Object storage failed: {exc}") from exc

    raw_qr_token, token_hash = generate_qr_token()

    scan = Scan(
        id=scan_id,
        kiosk_id=kiosk_id,
        device_scan_id=device_scan_id,
        status=ScanStatus.RECEIVED,
        payload_schema_version=schema_version,
        payload_checksum_sha256=checksum,
        captured_at=captured_at,
        received_at=received_at,
    )
    payload_meta = ScanPayloadMetadata(
        scan_id=scan_id,
        storage_uri=storage_uri,
        content_type="application/json",
        size_bytes=len(raw_bytes),
        checksum_sha256=checksum,
    )
    claim = ScanClaim(
        scan_id=scan_id,
        token_hash=token_hash,
        status=ClaimStatus.PENDING,
        expires_at=expires_at,
    )

    session.add(scan)
    session.add(payload_meta)
    session.add(claim)

    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        await storage.delete_object(object_key)
        winner = await _get_existing_scan(session, kiosk_id, device_scan_id)
        if winner is not None:
            return _resolve_duplicate(winner, checksum)
        raise IngestionPersistenceError("Database integrity conflict during scan ingestion.")
    except Exception as exc:
        await session.rollback()
        await storage.delete_object(object_key)
        raise IngestionPersistenceError(f"Database persistence failed: {exc}") from exc

    return IngestionResult(
        scan_id=scan.id,
        status="pending",
        qr_token=raw_qr_token,
        expires_at=expires_at,
        is_duplicate=False,
    )


async def _get_existing_scan(
    session: AsyncSession, kiosk_id: uuid.UUID, device_scan_id: str
) -> Scan | None:
    result = await session.execute(
        select(Scan).where(
            Scan.kiosk_id == kiosk_id,
            Scan.device_scan_id == device_scan_id,
        )
    )
    return result.scalar_one_or_none()


def _resolve_duplicate(existing: Scan, checksum: str) -> IngestionResult:
    if existing.payload_checksum_sha256 and existing.payload_checksum_sha256 != checksum:
        raise ScanConflictError(
            "A scan with this device_scan_id already exists with a different payload."
        )
    return IngestionResult(
        scan_id=existing.id,
        status="pending" if existing.status == ScanStatus.RECEIVED else existing.status.value,
        qr_token=None,
        expires_at=None,
        is_duplicate=True,
    )
