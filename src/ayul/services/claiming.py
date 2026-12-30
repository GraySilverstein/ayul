"""Atomic QR scan claiming service using PostgreSQL row-level locking."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.domain.security import hash_secret
from ayul.infrastructure.models import (
    ClaimStatus,
    IdempotencyRecord,
    JobStatus,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
    Scan,
    ScanClaim,
    ScanStatus,
    User,
)


class ClaimNotFoundError(Exception):
    """Raised when the presented QR token does not match any claim."""


class ClaimExpiredError(Exception):
    """Raised when the QR claim token has expired according to database time."""


class ClaimConflictError(Exception):
    """Raised when a scan is already claimed by another user or ineligible."""


class IdempotencyConflictError(Exception):
    """Raised when an Idempotency-Key is reused with a different request fingerprint."""


@dataclass(frozen=True)
class ClaimResult:
    scan_id: uuid.UUID
    ownership: str
    processing_status: str
    results_url: str


async def claim_scan_by_qr_token(
    *,
    session: AsyncSession,
    user: User,
    qr_token: str,
    idempotency_key: str | None = None,
) -> ClaimResult:
    """Atomically claim a scan for the authenticated user.

    Commits ownership, token consumption, processing job, outbox event,
    and optional idempotency record in a single PostgreSQL transaction.
    """
    user_id = user.id
    token_hash = hash_secret(qr_token)
    request_fingerprint = hash_secret(f"claim:{user_id}:{token_hash}")

    # 1. Check existing idempotency record first
    if idempotency_key:
        existing_idem = (
            await session.execute(
                select(IdempotencyRecord).where(
                    IdempotencyRecord.user_id == user_id,
                    IdempotencyRecord.key == idempotency_key,
                )
            )
        ).scalar_one_or_none()
        if existing_idem is not None:
            if existing_idem.request_fingerprint != request_fingerprint:
                raise IdempotencyConflictError(
                    "Idempotency-Key has already been used with a different request."
                )
            body = existing_idem.response_body
            return ClaimResult(
                scan_id=uuid.UUID(body["scan_id"]),
                ownership=body["ownership"],
                processing_status=body["processing_status"],
                results_url=body["results_url"],
            )

    # 2. Fetch database current UTC time for authoritative expiry check
    db_now = (await session.execute(select(func.now()))).scalar_one()

    # 3. Lock the claim row FOR UPDATE
    claim = (
        await session.execute(
            select(ScanClaim)
            .where(ScanClaim.token_hash == token_hash)
            .with_for_update()
        )
    ).scalar_one_or_none()

    if claim is None:
        raise ClaimNotFoundError("Invalid QR claim token.")

    # 4. If already claimed by the same user, allow idempotent recovery if key matches
    if claim.status == ClaimStatus.CLAIMED:
        if claim.claimed_by_user_id == user_id:
            result = ClaimResult(
                scan_id=claim.scan_id,
                ownership="confirmed",
                processing_status="pending",
                results_url=f"/api/v1/scans/{claim.scan_id}/results",
            )
            if idempotency_key:
                await _save_idempotency_record(
                    session, user_id, idempotency_key, request_fingerprint, result
                )
                await session.commit()
            return result
        raise ClaimConflictError("Scan has already been claimed by another user.")

    if claim.status != ClaimStatus.PENDING:
        raise ClaimConflictError(f"Claim token is no longer usable (status={claim.status.value}).")

    if claim.expires_at <= db_now:
        claim.status = ClaimStatus.EXPIRED
        await session.commit()
        raise ClaimExpiredError("QR claim token has expired.")

    # 5. Lock the scan row FOR UPDATE
    scan = (
        await session.execute(
            select(Scan).where(Scan.id == claim.scan_id).with_for_update()
        )
    ).scalar_one_or_none()

    if scan is None:
        raise ClaimNotFoundError("Associated scan not found.")

    if scan.user_id is not None and scan.user_id != user_id:
        raise ClaimConflictError("Scan is already owned by another user.")

    # 6. Atomically mutate ownership, token, job, outbox event, and idempotency record
    scan_id = scan.id
    scan.user_id = user_id
    scan.status = ScanStatus.CLAIMED
    scan.claimed_at = db_now

    claim.status = ClaimStatus.CLAIMED
    claim.claimed_by_user_id = user_id
    claim.claimed_at = db_now

    job_id = uuid.uuid4()
    job = ProcessingJob(
        id=job_id,
        scan_id=scan_id,
        job_type="scan.claimed.process",
        idempotency_key=f"scan_claim:{scan_id}",
        status=JobStatus.PENDING,
        attempt_count=0,
        scheduled_at=db_now,
    )
    outbox_event = OutboxEvent(
        id=uuid.uuid4(),
        aggregate_type="scan",
        aggregate_id=scan_id,
        event_type="scan.claimed",
        payload={
            "scan_id": str(scan_id),
            "job_id": str(job_id),
            "user_id": str(user_id),
            "idempotency_key": f"scan_claim:{scan_id}",
        },
        status=OutboxStatus.PENDING,
        retry_count=0,
        max_retries=5,
    )

    result = ClaimResult(
        scan_id=scan_id,
        ownership="confirmed",
        processing_status="pending",
        results_url=f"/api/v1/scans/{scan_id}/results",
    )

    session.add(job)
    session.add(outbox_event)
    if idempotency_key:
        await _save_idempotency_record(
            session, user_id, idempotency_key, request_fingerprint, result
        )

    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise ClaimConflictError("Concurrent claim conflict. Please retry.") from exc

    return result


async def _save_idempotency_record(
    session: AsyncSession,
    user_id: uuid.UUID,
    key: str,
    request_fingerprint: str,
    result: ClaimResult,
) -> None:
    record = IdempotencyRecord(
        user_id=user_id,
        key=key,
        request_fingerprint=request_fingerprint,
        scan_id=result.scan_id,
        response_status=200,
        response_body={
            "scan_id": str(result.scan_id),
            "ownership": result.ownership,
            "processing_status": result.processing_status,
            "results_url": result.results_url,
        },
    )
    session.add(record)
