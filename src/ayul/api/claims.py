"""QR claim, scan status, and scan results API endpoints."""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, status
from prometheus_client import Counter
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.api.user_auth import get_current_user
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import ProcessingJob, Scan, ScanResult, User
from ayul.services.claiming import (
    ClaimConflictError,
    ClaimExpiredError,
    ClaimNotFoundError,
    IdempotencyConflictError,
    claim_scan_by_qr_token,
)

router = APIRouter(prefix="/api/v1/scans", tags=["Scan Claiming & Access"])

SCAN_CLAIM_COUNTER = Counter(
    "ayul_scan_claim_total",
    "Total scan claim requests by outcome",
    ["outcome"],
)


class ClaimScanRequest(BaseModel):
    qr_token: str = Field(..., min_length=16, max_length=256)


class ClaimScanResponse(BaseModel):
    scan_id: uuid.UUID
    ownership: str
    processing_status: str
    results_url: str


class ScanStatusResponse(BaseModel):
    scan_id: uuid.UUID
    status: str
    processing_jobs: list[dict[str, Any]]


class ScanResultsResponse(BaseModel):
    scan_id: uuid.UUID
    status: str
    results: list[dict[str, Any]]


@router.post(
    "/claim",
    response_model=ClaimScanResponse,
    summary="Atomically claim a kiosk scan using its QR token",
    responses={
        200: {"description": "Scan claimed (or idempotent replay returned)."},
        401: {"description": "Missing or invalid user credentials."},
        404: {"description": "Invalid QR token."},
        409: {"description": "Scan already claimed or idempotency conflict."},
        410: {"description": "QR token expired."},
    },
)
async def claim_scan(
    body: ClaimScanRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> ClaimScanResponse:
    """Claim ownership of a scan atomically and emit a durable processing event."""
    try:
        result = await claim_scan_by_qr_token(
            session=session,
            user=user,
            qr_token=body.qr_token,
            idempotency_key=idempotency_key,
        )
    except ClaimNotFoundError as exc:
        SCAN_CLAIM_COUNTER.labels(outcome="not_found").inc()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except ClaimExpiredError as exc:
        SCAN_CLAIM_COUNTER.labels(outcome="expired").inc()
        raise HTTPException(status_code=status.HTTP_410_GONE, detail=str(exc)) from exc
    except (ClaimConflictError, IdempotencyConflictError) as exc:
        SCAN_CLAIM_COUNTER.labels(outcome="conflict").inc()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    SCAN_CLAIM_COUNTER.labels(outcome="confirmed").inc()
    return ClaimScanResponse(
        scan_id=result.scan_id,
        ownership=result.ownership,
        processing_status=result.processing_status,
        results_url=result.results_url,
    )


async def _get_owned_scan(session: AsyncSession, scan_id: uuid.UUID, user: User) -> Scan:
    scan = (await session.execute(select(Scan).where(Scan.id == scan_id))).scalar_one_or_none()
    if scan is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scan not found.")
    if scan.user_id != user.id:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied.")
    return scan


@router.get("/{scan_id}/status", response_model=ScanStatusResponse, summary="Get owned scan status")
async def get_scan_status(
    scan_id: uuid.UUID,
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> ScanStatusResponse:
    scan = await _get_owned_scan(session, scan_id, user)
    jobs = (
        await session.execute(select(ProcessingJob).where(ProcessingJob.scan_id == scan.id))
    ).scalars().all()
    return ScanStatusResponse(
        scan_id=scan.id,
        status=scan.status.value,
        processing_jobs=[
            {"id": str(j.id), "job_type": j.job_type, "status": j.status.value, "attempts": j.attempt_count}
            for j in jobs
        ],
    )


@router.get(
    "/{scan_id}/results", response_model=ScanResultsResponse, summary="Get owned scan results"
)
async def get_scan_results(
    scan_id: uuid.UUID,
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> ScanResultsResponse:
    scan = await _get_owned_scan(session, scan_id, user)
    rows = (
        await session.execute(
            select(ScanResult).where(ScanResult.scan_id == scan.id).order_by(ScanResult.version.desc())
        )
    ).scalars().all()
    return ScanResultsResponse(
        scan_id=scan.id,
        status=scan.status.value,
        results=[
            {
                "id": str(r.id),
                "version": r.version,
                "summary_metrics": r.summary_metrics,
                "computed_at": r.computed_at.isoformat(),
            }
            for r in rows
        ],
    )
