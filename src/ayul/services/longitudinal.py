"""Longitudinal analysis orchestration service (versioned, never overwrites history)."""

from __future__ import annotations

import hashlib
import uuid
from collections import defaultdict

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.domain.longitudinal import (
    ALGORITHM_VERSION,
    Observation,
    compute_baseline,
    compute_data_watermark,
    detect_changes,
    is_late_arriving,
)
from ayul.infrastructure.database import utc_now
from ayul.infrastructure.models import (
    LongitudinalAnalysis,
    LongitudinalInsight,
    NormalizedMeasurement,
)
from ayul.infrastructure.models import (
    PersonalBaseline as PersonalBaselineModel,
)


def _user_lock_key(user_id: uuid.UUID) -> int:
    """Derive a signed 64-bit integer advisory lock key from a user UUID."""
    digest = hashlib.sha256(f"ayul:longitudinal:{user_id}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


async def run_longitudinal_analysis_for_user(
    *,
    session: AsyncSession,
    user_id: uuid.UUID,
    trigger_scan_id: uuid.UUID | None = None,
    trigger_reason: str | None = None,
    commit: bool = True,
) -> LongitudinalAnalysis:
    """Compute and persist a new versioned longitudinal analysis for a user.

    Serializes concurrent runs per user with PostgreSQL pg_advisory_xact_lock.
    Never overwrites historical analyses or baseline versions.
    """
    await session.execute(
        text("SELECT pg_advisory_xact_lock(:key)"),
        {"key": _user_lock_key(user_id)},
    )

    rows = (
        await session.execute(
            select(NormalizedMeasurement)
            .where(NormalizedMeasurement.user_id == user_id)
            .order_by(NormalizedMeasurement.captured_at.asc(), NormalizedMeasurement.scan_id.asc())
        )
    ).scalars().all()

    by_metric: dict[str, list[Observation]] = defaultdict(list)
    all_obs: list[Observation] = []
    for r in rows:
        obs = Observation(
            scan_id=str(r.scan_id),
            value=float(r.value),
            unit=r.canonical_unit,
            captured_at=r.captured_at,
            metric=r.metric,
            source_schema_version=r.source_schema_version,
        )
        by_metric[r.metric].append(obs)
        all_obs.append(obs)

    # Detect late-arriving scan if trigger_reason not explicitly provided
    resolved_reason = trigger_reason or "new_scan"
    if trigger_reason is None and trigger_scan_id is not None and rows:
        trigger_times = [r.captured_at for r in rows if r.scan_id == trigger_scan_id]
        other_times = [r.captured_at for r in rows if r.scan_id != trigger_scan_id]
        if trigger_times and other_times and is_late_arriving(max(trigger_times), max(other_times)):
            resolved_reason = "late_arriving_scan"

    watermark = compute_data_watermark(all_obs)
    latest_version = (
        await session.execute(
            select(func.coalesce(func.max(LongitudinalAnalysis.version), 0)).where(
                LongitudinalAnalysis.user_id == user_id
            )
        )
    ).scalar_one()
    next_version = int(latest_version) + 1
    now = utc_now()

    baseline_versions: dict[str, int] = {}
    pending_insights = []

    for metric, obs_list in sorted(by_metric.items()):
        from ayul.domain.longitudinal import MIN_BASELINE_SAMPLES

        eval_obs = obs_list[:-1] if len(obs_list) >= MIN_BASELINE_SAMPLES + 1 else obs_list
        stats = compute_baseline(eval_obs)
        prev_b_ver = (
            await session.execute(
                select(func.coalesce(func.max(PersonalBaselineModel.version), 0)).where(
                    PersonalBaselineModel.user_id == user_id,
                    PersonalBaselineModel.metric == metric,
                )
            )
        ).scalar_one()
        b_ver = int(prev_b_ver) + 1
        b_watermark = compute_data_watermark(eval_obs)

        session.add(
            PersonalBaselineModel(
                user_id=user_id,
                metric=metric,
                version=b_ver,
                baseline_value=stats.baseline_value,
                dispersion_value=stats.dispersion_value,
                method=stats.method,
                sample_count=stats.sample_count,
                window_start=stats.window_start,
                window_end=stats.window_end,
                data_watermark=b_watermark,
                confidence=stats.confidence,
                algorithm_version=ALGORITHM_VERSION,
                calculated_at=now,
            )
        )
        baseline_versions[metric] = b_ver
        pending_insights.extend(detect_changes(metric, obs_list, stats, next_version))

    window_start = min((o.captured_at for o in all_obs), default=None)
    window_end = max((o.captured_at for o in all_obs), default=None)

    analysis = LongitudinalAnalysis(
        id=uuid.uuid4(),
        user_id=user_id,
        version=next_version,
        status="completed",
        algorithm_version=ALGORITHM_VERSION,
        window_start=window_start,
        window_end=window_end,
        data_watermark=watermark,
        trigger_reason=resolved_reason,
        trigger_scan_id=trigger_scan_id,
        baseline_versions=baseline_versions,
        summary_metadata={
            "metric_count": len(by_metric),
            "observation_count": len(all_obs),
            "insight_count": len(pending_insights),
        },
        generated_at=now,
    )
    session.add(analysis)
    await session.flush()

    for ins in pending_insights:
        session.add(
            LongitudinalInsight(
                user_id=user_id,
                analysis_id=analysis.id,
                metric=ins.metric,
                category=ins.category,
                severity=ins.severity,
                observed_value=ins.observed_value,
                baseline_value=ins.baseline_value,
                deviation_magnitude=ins.deviation_magnitude,
                supporting_scan_ids=ins.supporting_scan_ids,
                explanation=ins.explanation,
                detection_rule_id=ins.detection_rule_id,
                algorithm_version=ins.algorithm_version,
                created_at=now,
            )
        )

    if commit:
        await session.commit()
        await session.refresh(analysis)
    else:
        await session.flush()
    return analysis
