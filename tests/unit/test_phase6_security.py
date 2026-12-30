"""Unit tests for Phase 6 cryptographic helpers and payload validation."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from ayul.api.scans import ScanIngestRequest
from ayul.domain.security import (
    canonical_json_bytes,
    generate_api_key,
    generate_qr_token,
    hash_secret,
    sha256_bytes,
    verify_secret,
)


def test_api_key_generation_and_verification() -> None:
    raw, prefix, digest = generate_api_key()
    assert raw.startswith("ayul_k_")
    assert raw.startswith(prefix)
    assert verify_secret(raw, digest) is True
    assert verify_secret(raw + "x", digest) is False


def test_qr_token_generation_is_unique_and_hashed() -> None:
    raw1, hash1 = generate_qr_token()
    raw2, hash2 = generate_qr_token()
    assert raw1 != raw2
    assert hash1 != hash2
    assert hash_secret(raw1) == hash1
    assert raw1 != hash1


def test_canonical_json_checksum_is_deterministic() -> None:
    p1 = {"b": 2, "a": 1}
    p2 = {"a": 1, "b": 2}
    assert sha256_bytes(canonical_json_bytes(p1)) == sha256_bytes(canonical_json_bytes(p2))


def test_scan_payload_validation_accepts_valid() -> None:
    req = ScanIngestRequest(
        schema_version="1.0",
        device_scan_id="dev-001",
        captured_at=datetime.now(UTC),
        measurements=[{"metric": "heart_rate", "value": 72.0, "unit": "bpm"}],
    )
    assert req.schema_version == "1.0"


def test_scan_payload_validation_rejects_invalid_unit() -> None:
    with pytest.raises(ValidationError):
        ScanIngestRequest(
            schema_version="1.0",
            device_scan_id="dev-002",
            captured_at=datetime.now(UTC),
            measurements=[{"metric": "heart_rate", "value": 72.0, "unit": "invalid_unit"}],
        )


def test_scan_payload_validation_rejects_naive_timestamp() -> None:
    with pytest.raises(ValidationError):
        ScanIngestRequest(
            schema_version="1.0",
            device_scan_id="dev-003",
            captured_at=datetime(2026, 12, 30, 12, 0, 0),
            measurements=[{"metric": "heart_rate", "value": 72.0, "unit": "bpm"}],
        )
