"""Unit tests for Phase 8.3 strict payload validation and unit conversion."""

import json

import pytest

from ayul.workers.celery_app import _parse_and_validate_measurements


def _encode(obj: dict) -> bytes:
    return json.dumps(obj).encode("utf-8")


def test_valid_payload_and_fahrenheit_to_celsius_conversion() -> None:
    raw = _encode(
        {
            "schema_version": "1.0",
            "measurements": [
                {"metric": "heart_rate", "value": 72, "unit": "bpm"},
                {"metric": "body_temp", "value": 98.6, "unit": "F"},
            ],
        }
    )
    schema_ver, items = _parse_and_validate_measurements(raw)
    assert schema_ver == "1.0"
    assert len(items) == 2
    assert items[0]["value"] == 72.0
    assert items[0]["unit"] == "bpm"
    assert items[0]["conversion"] is None
    assert items[1]["value"] == 37.0
    assert items[1]["unit"] == "C"
    assert items[1]["original_value"] == 98.6
    assert items[1]["original_unit"] == "F"
    assert items[1]["conversion"] == "F_to_C"


def test_rejects_unsupported_schema_version() -> None:
    raw = _encode(
        {
            "schema_version": "9.9",
            "measurements": [{"metric": "heart_rate", "value": 72, "unit": "bpm"}],
        }
    )
    with pytest.raises(ValueError, match="Unsupported schema_version"):
        _parse_and_validate_measurements(raw)


def test_rejects_unsupported_unit() -> None:
    raw = _encode(
        {
            "schema_version": "1.0",
            "measurements": [{"metric": "heart_rate", "value": 72, "unit": "xyz"}],
        }
    )
    with pytest.raises(ValueError, match="Unsupported unit"):
        _parse_and_validate_measurements(raw)


def test_rejects_duplicate_metric_in_payload() -> None:
    raw = _encode(
        {
            "schema_version": "1.0",
            "measurements": [
                {"metric": "heart_rate", "value": 72, "unit": "bpm"},
                {"metric": "heart_rate", "value": 75, "unit": "bpm"},
            ],
        }
    )
    with pytest.raises(ValueError, match="Duplicate metric"):
        _parse_and_validate_measurements(raw)


def test_rejects_bool_and_non_finite_values() -> None:
    for bad in (True, float("nan"), float("inf")):
        raw = _encode(
            {
                "schema_version": "1.0",
                "measurements": [{"metric": "heart_rate", "value": bad, "unit": "bpm"}],
            }
        )
        with pytest.raises(ValueError):
            _parse_and_validate_measurements(raw)
