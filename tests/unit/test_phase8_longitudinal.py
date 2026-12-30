"""Unit tests for Phase 8 deterministic longitudinal baseline and change detection."""

from datetime import UTC, datetime

from ayul.domain.longitudinal import (
    Observation,
    compute_baseline,
    compute_data_watermark,
    detect_changes,
    is_late_arriving,
)


def _obs(scan_id: str, value: float, month: int) -> Observation:
    return Observation(
        scan_id=scan_id,
        value=value,
        unit="bpm",
        captured_at=datetime(2026, month, 15, 10, 0, tzinfo=UTC),
    )


def test_insufficient_samples_baseline_and_insight() -> None:
    obs = [_obs("s1", 70.0, 1), _obs("s2", 72.0, 2)]
    base = compute_baseline(obs)
    assert base.confidence == "insufficient"
    assert base.baseline_value is None

    insights = detect_changes("heart_rate", obs, base, analysis_version=1)
    assert len(insights) == 1
    assert insights[0].category == "insufficient_evidence"
    assert insights[0].severity == "info"


def test_stable_baseline_and_significant_deviation() -> None:
    obs = [
        _obs("s1", 70.0, 1),
        _obs("s2", 71.0, 2),
        _obs("s3", 69.0, 3),
        _obs("s4", 70.0, 4),
        _obs("s5", 95.0, 5),
    ]
    base = compute_baseline(obs)
    assert base.baseline_value == 70.0
    assert base.confidence == "moderate"

    insights = detect_changes("heart_rate", obs, base, analysis_version=2)
    assert insights[0].category == "significant_deviation"
    assert insights[0].severity in {"moderate", "high"}
    assert "robust z=" in insights[0].explanation


def test_persistent_deviation_detected() -> None:
    obs = [
        _obs("s1", 70.0, 1),
        _obs("s2", 70.0, 2),
        _obs("s3", 71.0, 3),
        _obs("s4", 69.0, 4),
        _obs("s5", 90.0, 5),
        _obs("s6", 92.0, 6),
    ]
    base = compute_baseline(obs)
    insights = detect_changes("heart_rate", obs, base, analysis_version=3)
    assert insights[0].category == "persistent_deviation"
    assert len(insights[0].supporting_scan_ids) == 2


def test_late_arrival_and_watermark_reproducibility() -> None:
    o_jan = _obs("jan", 70.0, 1)
    o_mar = _obs("mar", 72.0, 3)
    o_apr = _obs("apr", 71.0, 4)

    assert is_late_arriving(o_mar.captured_at, o_apr.captured_at) is True
    assert is_late_arriving(o_apr.captured_at, o_mar.captured_at) is False

    w1 = compute_data_watermark([o_apr, o_jan, o_mar])
    w2 = compute_data_watermark([o_jan, o_mar, o_apr])
    assert w1 == w2
