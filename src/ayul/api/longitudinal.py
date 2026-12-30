"""Authenticated, tenant-isolated longitudinal intelligence API endpoints."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.api.user_auth import get_current_user
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import (
    LongitudinalAnalysis,
    LongitudinalInsight,
    NormalizedMeasurement,
    PersonalBaseline,
    User,
)

router = APIRouter(prefix="/api/v1/longitudinal", tags=["Longitudinal Intelligence"])


@router.get("/overview", summary="Personal longitudinal overview")
async def get_overview(
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    latest_analysis = (
        await session.execute(
            select(LongitudinalAnalysis)
            .where(LongitudinalAnalysis.user_id == user.id)
            .order_by(desc(LongitudinalAnalysis.version))
            .limit(1)
        )
    ).scalar_one_or_none()

    metrics_rows = (
        await session.execute(
            select(NormalizedMeasurement.metric)
            .where(NormalizedMeasurement.user_id == user.id)
            .distinct()
        )
    ).scalars().all()

    recent_insights: list[dict[str, Any]] = []
    if latest_analysis is not None:
        ins_rows = (
            await session.execute(
                select(LongitudinalInsight)
                .where(
                    LongitudinalInsight.user_id == user.id,
                    LongitudinalInsight.analysis_id == latest_analysis.id,
                )
                .order_by(desc(LongitudinalInsight.created_at))
                .limit(10)
            )
        ).scalars().all()
        recent_insights = [
            {
                "id": str(i.id),
                "metric": i.metric,
                "category": i.category,
                "severity": i.severity,
                "observed_value": i.observed_value,
                "baseline_value": i.baseline_value,
                "deviation_magnitude": i.deviation_magnitude,
                "explanation": i.explanation,
                "detection_rule_id": i.detection_rule_id,
            }
            for i in ins_rows
        ]

    return {
        "available_metrics": sorted(metrics_rows),
        "latest_analysis_version": latest_analysis.version if latest_analysis else None,
        "last_analysis_at": (
            latest_analysis.generated_at.isoformat() if latest_analysis else None
        ),
        "trigger_reason": latest_analysis.trigger_reason if latest_analysis else None,
        "baseline_versions": latest_analysis.baseline_versions if latest_analysis else {},
        "recent_insights": recent_insights,
    }


@router.get("/measurements", summary="Chronological normalized measurement history")
async def get_measurements(
    metric: str | None = Query(default=None),
    captured_from: datetime | None = Query(default=None),
    captured_to: datetime | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    stmt = select(NormalizedMeasurement).where(NormalizedMeasurement.user_id == user.id)
    if metric:
        stmt = stmt.where(NormalizedMeasurement.metric == metric)
    if captured_from:
        stmt = stmt.where(NormalizedMeasurement.captured_at >= captured_from)
    if captured_to:
        stmt = stmt.where(NormalizedMeasurement.captured_at <= captured_to)
    stmt = stmt.order_by(NormalizedMeasurement.captured_at.asc()).limit(limit).offset(offset)
    rows = (await session.execute(stmt)).scalars().all()
    return {
        "items": [
            {
                "id": str(r.id),
                "scan_id": str(r.scan_id),
                "metric": r.metric,
                "value": r.value,
                "canonical_unit": r.canonical_unit,
                "original_value": r.original_value,
                "original_unit": r.original_unit,
                "captured_at": r.captured_at.isoformat(),
                "received_at": r.received_at.isoformat(),
                "source_schema_version": r.source_schema_version,
            }
            for r in rows
        ],
        "limit": limit,
        "offset": offset,
    }


@router.get("/baselines", summary="Personal baseline history per metric")
async def get_baselines(
    metric: str | None = Query(default=None),
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    stmt = select(PersonalBaseline).where(PersonalBaseline.user_id == user.id)
    if metric:
        stmt = stmt.where(PersonalBaseline.metric == metric)
    stmt = stmt.order_by(PersonalBaseline.metric.asc(), desc(PersonalBaseline.version))
    rows = (await session.execute(stmt)).scalars().all()
    return {
        "items": [
            {
                "id": str(b.id),
                "metric": b.metric,
                "version": b.version,
                "baseline_value": b.baseline_value,
                "dispersion_value": b.dispersion_value,
                "method": b.method,
                "sample_count": b.sample_count,
                "confidence": b.confidence,
                "window_start": b.window_start.isoformat() if b.window_start else None,
                "window_end": b.window_end.isoformat() if b.window_end else None,
                "data_watermark": b.data_watermark,
                "algorithm_version": b.algorithm_version,
                "calculated_at": b.calculated_at.isoformat(),
            }
            for b in rows
        ]
    }


@router.get("/insights", summary="Explainable longitudinal insights")
async def get_insights(
    metric: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    stmt = select(LongitudinalInsight).where(LongitudinalInsight.user_id == user.id)
    if metric:
        stmt = stmt.where(LongitudinalInsight.metric == metric)
    if severity:
        stmt = stmt.where(LongitudinalInsight.severity == severity)
    stmt = stmt.order_by(desc(LongitudinalInsight.created_at)).limit(limit).offset(offset)
    rows = (await session.execute(stmt)).scalars().all()
    return {
        "items": [
            {
                "id": str(i.id),
                "analysis_id": str(i.analysis_id),
                "metric": i.metric,
                "category": i.category,
                "severity": i.severity,
                "observed_value": i.observed_value,
                "baseline_value": i.baseline_value,
                "deviation_magnitude": i.deviation_magnitude,
                "supporting_scan_ids": i.supporting_scan_ids,
                "explanation": i.explanation,
                "detection_rule_id": i.detection_rule_id,
                "algorithm_version": i.algorithm_version,
                "created_at": i.created_at.isoformat(),
            }
            for i in rows
        ],
        "limit": limit,
        "offset": offset,
    }


@router.get("/analyses", summary="Longitudinal analysis version history")
async def get_analyses(
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    rows = (
        await session.execute(
            select(LongitudinalAnalysis)
            .where(LongitudinalAnalysis.user_id == user.id)
            .order_by(desc(LongitudinalAnalysis.version))
        )
    ).scalars().all()
    return {
        "items": [
            {
                "id": str(a.id),
                "version": a.version,
                "status": a.status,
                "algorithm_version": a.algorithm_version,
                "trigger_reason": a.trigger_reason,
                "trigger_scan_id": str(a.trigger_scan_id) if a.trigger_scan_id else None,
                "data_watermark": a.data_watermark,
                "baseline_versions": a.baseline_versions,
                "summary_metadata": a.summary_metadata,
                "generated_at": a.generated_at.isoformat(),
            }
            for a in rows
        ]
    }


@router.get("/analyses/{analysis_id}", summary="Detailed longitudinal analysis snapshot")
async def get_analysis_detail(
    analysis_id: uuid.UUID,
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    analysis = (
        await session.execute(
            select(LongitudinalAnalysis).where(LongitudinalAnalysis.id == analysis_id)
        )
    ).scalar_one_or_none()
    if analysis is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Analysis not found.")
    if analysis.user_id != user.id:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied.")

    insights = (
        await session.execute(
            select(LongitudinalInsight).where(LongitudinalInsight.analysis_id == analysis.id)
        )
    ).scalars().all()

    return {
        "id": str(analysis.id),
        "version": analysis.version,
        "status": analysis.status,
        "algorithm_version": analysis.algorithm_version,
        "trigger_reason": analysis.trigger_reason,
        "trigger_scan_id": str(analysis.trigger_scan_id) if analysis.trigger_scan_id else None,
        "data_watermark": analysis.data_watermark,
        "baseline_versions": analysis.baseline_versions,
        "summary_metadata": analysis.summary_metadata,
        "generated_at": analysis.generated_at.isoformat(),
        "insights": [
            {
                "id": str(i.id),
                "metric": i.metric,
                "category": i.category,
                "severity": i.severity,
                "observed_value": i.observed_value,
                "baseline_value": i.baseline_value,
                "deviation_magnitude": i.deviation_magnitude,
                "supporting_scan_ids": i.supporting_scan_ids,
                "explanation": i.explanation,
                "detection_rule_id": i.detection_rule_id,
            }
            for i in insights
        ],
    }


@router.get("/jobs", summary="List authenticated user's longitudinal analysis jobs")
async def list_analysis_jobs(
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    from ayul.infrastructure.models import AnalysisJob

    rows = (
        await session.execute(
            select(AnalysisJob)
            .where(AnalysisJob.user_id == user.id)
            .order_by(desc(AnalysisJob.created_at))
        )
    ).scalars().all()
    return {
        "items": [
            {
                "id": str(j.id),
                "status": j.status.value,
                "trigger_scan_id": str(j.trigger_scan_id) if j.trigger_scan_id else None,
                "analysis_id": str(j.analysis_id) if j.analysis_id else None,
                "attempt_count": j.attempt_count,
                "last_error": j.last_error,
                "created_at": j.created_at.isoformat(),
                "completed_at": j.completed_at.isoformat() if j.completed_at else None,
            }
            for j in rows
        ]
    }


@router.get("/jobs/{job_id}", summary="Get a single longitudinal analysis job (owner only)")
async def get_analysis_job(
    job_id: uuid.UUID,
    user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    from ayul.infrastructure.models import AnalysisJob

    job = (
        await session.execute(select(AnalysisJob).where(AnalysisJob.id == job_id))
    ).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Analysis job not found.")
    if job.user_id != user.id:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied.")
    return {
        "id": str(job.id),
        "status": job.status.value,
        "trigger_scan_id": str(job.trigger_scan_id) if job.trigger_scan_id else None,
        "analysis_id": str(job.analysis_id) if job.analysis_id else None,
        "attempt_count": job.attempt_count,
        "last_error": job.last_error,
        "created_at": job.created_at.isoformat(),
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }
