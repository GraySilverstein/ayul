"""Kiosk scan ingestion API endpoint."""

from __future__ import annotations

import math
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Response, status
from prometheus_client import Counter
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.api.kiosk_auth import authenticate_kiosk
from ayul.core.config import get_settings
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import Kiosk
from ayul.infrastructure.storage import ObjectStorage, S3ObjectStorage
from ayul.services.ingestion import (
    IngestionPersistenceError,
    ScanConflictError,
    ingest_scan,
)

router = APIRouter(prefix="/api/v1/kiosks", tags=["Kiosk Ingestion"])

SCAN_INGEST_COUNTER = Counter(
    "ayul_kiosk_scan_ingest_total",
    "Total kiosk scan ingestion requests by outcome",
    ["outcome"],
)

ALLOWED_SCHEMA_VERSIONS = frozenset({"1.0"})
ALLOWED_UNITS = frozenset({"bpm", "mmHg", "C", "F", "percent", "kg", "cm", "mg/dL", "score"})


class MeasurementItem(BaseModel):
    metric: str = Field(..., min_length=1, max_length=64)
    value: float
    unit: str = Field(..., min_length=1, max_length=16)

    @field_validator("value")
    @classmethod
    def validate_value_finite(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("Measurement value must be a finite number (NaN/Inf rejected).")
        return v

    @field_validator("unit")
    @classmethod
    def validate_unit(cls, v: str) -> str:
        if v not in ALLOWED_UNITS:
            raise ValueError(f"Unsupported unit '{v}'. Allowed: {sorted(ALLOWED_UNITS)}")
        return v


class ScanIngestRequest(BaseModel):
    schema_version: str = Field(default="1.0", max_length=32)
    device_scan_id: str = Field(..., min_length=1, max_length=128)
    captured_at: datetime
    measurements: list[MeasurementItem] = Field(..., min_length=1, max_length=100)

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, v: str) -> str:
        if v not in ALLOWED_SCHEMA_VERSIONS:
            raise ValueError(
                f"Unsupported schema_version '{v}'. Allowed: {sorted(ALLOWED_SCHEMA_VERSIONS)}"
            )
        return v

    @field_validator("captured_at")
    @classmethod
    def validate_captured_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("captured_at must include a timezone offset (UTC preferred).")
        return v.astimezone(UTC)


class ScanIngestResponse(BaseModel):
    scan_id: uuid.UUID
    status: str
    qr_token: str | None = None
    expires_at: datetime | None = None


def get_object_storage() -> ObjectStorage:
    """FastAPI dependency returning the configured S3/MinIO object storage adapter."""
    return S3ObjectStorage(get_settings())


@router.post(
    "/scans",
    response_model=ScanIngestResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Ingest a kiosk scan",
    responses={
        200: {"description": "Duplicate idempotent upload; returns existing scan reference."},
        201: {"description": "Scan durably stored; returns one-time QR claim token."},
        401: {"description": "Missing or invalid kiosk credentials."},
        403: {"description": "Kiosk is inactive or revoked."},
        409: {"description": "Duplicate device_scan_id with conflicting payload."},
        429: {"description": "Kiosk rate limit exceeded."},
        503: {"description": "Durable persistence (storage or database) unavailable."},
    },
)
async def create_kiosk_scan(
    body: ScanIngestRequest,
    response: Response,
    kiosk: Kiosk = Depends(authenticate_kiosk),
    session: AsyncSession = Depends(get_db_session),
    storage: ObjectStorage = Depends(get_object_storage),
) -> ScanIngestResponse:
    """Authenticate kiosk, validate payload, persist durably, and issue a 120s QR claim token."""
    try:
        result = await ingest_scan(
            session=session,
            storage=storage,
            kiosk=kiosk,
            device_scan_id=body.device_scan_id,
            schema_version=body.schema_version,
            captured_at=body.captured_at,
            payload=body.model_dump(mode="json"),
        )
    except ScanConflictError as exc:
        SCAN_INGEST_COUNTER.labels(outcome="conflict").inc()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except IngestionPersistenceError as exc:
        SCAN_INGEST_COUNTER.labels(outcome="error").inc()
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Scan could not be durably persisted. Please retry.",
        ) from exc

    if result.is_duplicate:
        SCAN_INGEST_COUNTER.labels(outcome="duplicate").inc()
        response.status_code = status.HTTP_200_OK
    else:
        SCAN_INGEST_COUNTER.labels(outcome="created").inc()

    return ScanIngestResponse(
        scan_id=result.scan_id,
        status=result.status,
        qr_token=result.qr_token,
        expires_at=result.expires_at,
    )
