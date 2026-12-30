"""Deterministic longitudinal baseline and change-detection algorithms.

IMPORTANT: All outputs are statistical descriptions of an individual's recorded
history, NOT clinical reference ranges or medical diagnoses.
"""

from __future__ import annotations

import hashlib
import json
import statistics
from dataclasses import dataclass
from datetime import datetime

ALGORITHM_VERSION = "longitudinal-v1.1"
MIN_BASELINE_SAMPLES = 3


@dataclass(frozen=True)
class Observation:
    scan_id: str
    value: float
    unit: str
    captured_at: datetime
    metric: str = ""
    source_schema_version: str = "1.0"


@dataclass(frozen=True)
class BaselineStats:
    method: str
    sample_count: int
    baseline_value: float | None
    dispersion_value: float | None
    confidence: str
    window_start: datetime | None
    window_end: datetime | None


@dataclass(frozen=True)
class InsightCandidate:
    metric: str
    category: str
    severity: str
    observed_value: float | None
    baseline_value: float | None
    deviation_magnitude: float | None
    supporting_scan_ids: list[str]
    explanation: str
    detection_rule_id: str
    algorithm_version: str = ALGORITHM_VERSION


def compute_data_watermark(observations: list[Observation]) -> str:
    """Compute a deterministic SHA-256 watermark over canonically sorted observations.

    Includes: scan_id, metric, normalized value, canonical unit, captured_at,
    and source_schema_version so any change alters the fingerprint.
    """
    ordered = sorted(
        observations,
        key=lambda o: (o.captured_at, o.metric, o.scan_id, o.unit, o.value),
    )
    records = [
        {
            "scan_id": o.scan_id,
            "metric": o.metric,
            "value": round(float(o.value), 6),
            "unit": o.unit,
            "captured_at": o.captured_at.isoformat(),
            "schema_version": o.source_schema_version,
        }
        for o in ordered
    ]
    serialized = json.dumps(records, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(serialized).hexdigest()


def is_late_arriving(new_captured_at: datetime, existing_max_captured_at: datetime | None) -> bool:
    """Return True if the scan's capture timestamp predates an already-recorded scan."""
    if existing_max_captured_at is None:
        return False
    return new_captured_at < existing_max_captured_at


def compute_baseline(observations: list[Observation]) -> BaselineStats:
    """Compute a robust personal baseline using median and MAD."""
    ordered = sorted(observations, key=lambda o: (o.captured_at, o.scan_id))
    n = len(ordered)
    if n == 0:
        return BaselineStats(
            method="median_mad_v1",
            sample_count=0,
            baseline_value=None,
            dispersion_value=None,
            confidence="insufficient",
            window_start=None,
            window_end=None,
        )

    values = [o.value for o in ordered]
    if n < MIN_BASELINE_SAMPLES:
        return BaselineStats(
            method="median_mad_v1",
            sample_count=n,
            baseline_value=None,
            dispersion_value=None,
            confidence="insufficient",
            window_start=ordered[0].captured_at,
            window_end=ordered[-1].captured_at,
        )

    median_val = float(statistics.median(values))
    abs_devs = [abs(v - median_val) for v in values]
    mad = float(statistics.median(abs_devs))
    confidence = "low" if n < 5 else ("moderate" if n < 10 else "high")

    return BaselineStats(
        method="median_mad_v1",
        sample_count=n,
        baseline_value=round(median_val, 4),
        dispersion_value=round(mad, 4),
        confidence=confidence,
        window_start=ordered[0].captured_at,
        window_end=ordered[-1].captured_at,
    )


def detect_changes(
    metric: str,
    observations: list[Observation],
    baseline: BaselineStats,
    analysis_version: int,
) -> list[InsightCandidate]:
    """Compare the latest observation against a prior-only baseline (no self-leakage).

    When at least MIN_BASELINE_SAMPLES + 1 observations exist, the evaluation
    baseline is computed from observations[:-1] so an extreme new observation
    cannot contaminate the baseline used to evaluate itself.
    """
    ordered = sorted(observations, key=lambda o: (o.captured_at, o.scan_id))
    if not ordered:
        return []

    latest = ordered[-1]
    eval_baseline = baseline
    if len(ordered) >= MIN_BASELINE_SAMPLES + 1:
        eval_baseline = compute_baseline(ordered[:-1])

    if eval_baseline.baseline_value is None or eval_baseline.sample_count < MIN_BASELINE_SAMPLES:
        return [
            InsightCandidate(
                metric=metric,
                category="insufficient_evidence",
                severity="info",
                observed_value=round(latest.value, 4),
                baseline_value=None,
                deviation_magnitude=None,
                supporting_scan_ids=[o.scan_id for o in ordered],
                explanation=(
                    f"Only {eval_baseline.sample_count} prior observation(s) recorded for '{metric}'. "
                    f"At least {MIN_BASELINE_SAMPLES} are required to establish a personal baseline "
                    f"(analysis v{analysis_version}, {ALGORITHM_VERSION})."
                ),
                detection_rule_id="rule.insufficient_samples.v1",
            )
        ]

    base_val = eval_baseline.baseline_value
    # Robust scale from MAD (1.4826 * MAD approximates SD for normal distributions)
    scale = (eval_baseline.dispersion_value or 0.0) * 1.4826
    if scale < 1e-6:
        scale = max(abs(base_val) * 0.05, 1.0)

    def _z(v: float) -> float:
        return (v - base_val) / scale

    latest_z = _z(latest.value)
    abs_z = abs(latest_z)

    # Check persistent deviation across last 2 observations in the same direction
    if len(ordered) >= 2:
        prev = ordered[-2]
        prev_z = _z(prev.value)
        if abs(latest_z) >= 2.0 and abs(prev_z) >= 2.0 and (latest_z * prev_z > 0):
            direction = "above" if latest_z > 0 else "below"
            return [
                InsightCandidate(
                    metric=metric,
                    category="persistent_deviation",
                    severity="high" if abs_z >= 3.0 else "moderate",
                    observed_value=round(latest.value, 4),
                    baseline_value=base_val,
                    deviation_magnitude=round(latest_z, 3),
                    supporting_scan_ids=[prev.scan_id, latest.scan_id],
                    explanation=(
                        f"The last 2 recorded '{metric}' observations ({prev.value:.2f} and "
                        f"{latest.value:.2f} {latest.unit}) are persistently {direction} the "
                        f"prior personal baseline median of {base_val:.2f} {latest.unit} "
                        f"(latest z={latest_z:+.2f}, rule=rule.persistent_deviation.v1, "
                        f"analysis v{analysis_version}, {ALGORITHM_VERSION})."
                    ),
                    detection_rule_id="rule.persistent_deviation.v1",
                )
            ]

    if abs_z >= 2.5:
        direction = "above" if latest_z > 0 else "below"
        return [
            InsightCandidate(
                metric=metric,
                category="significant_deviation",
                severity="moderate" if abs_z < 3.5 else "high",
                observed_value=round(latest.value, 4),
                baseline_value=base_val,
                deviation_magnitude=round(latest_z, 3),
                supporting_scan_ids=[latest.scan_id],
                explanation=(
                    f"Latest recorded '{metric}' ({latest.value:.2f} {latest.unit}) is {direction} "
                    f"the prior personal baseline median of {base_val:.2f} {latest.unit} "
                    f"(robust z={latest_z:+.2f}, rule=rule.significant_deviation.v1, "
                    f"analysis v{analysis_version}, {ALGORITHM_VERSION})."
                ),
                detection_rule_id="rule.significant_deviation.v1",
            )
        ]

    return [
        InsightCandidate(
            metric=metric,
            category="stable",
            severity="info",
            observed_value=round(latest.value, 4),
            baseline_value=base_val,
            deviation_magnitude=round(latest_z, 3),
            supporting_scan_ids=[latest.scan_id],
            explanation=(
                f"Latest recorded '{metric}' ({latest.value:.2f} {latest.unit}) is consistent with "
                f"the prior personal baseline median of {base_val:.2f} {latest.unit} "
                f"(robust z={latest_z:+.2f}, analysis v{analysis_version}, {ALGORITHM_VERSION})."
            ),
            detection_rule_id="rule.baseline_stable.v1",
        )
    ]
