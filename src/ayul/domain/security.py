"""Cryptographic helpers for kiosk credentials and QR claim tokens."""

import hashlib
import hmac
import json
import secrets
from typing import Any


def hash_secret(raw: str) -> str:
    """Return the lowercase SHA-256 hex digest of a secret or token."""
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def verify_secret(raw: str, stored_hash: str) -> bool:
    """Verify a raw secret against a stored SHA-256 hash in constant time."""
    return hmac.compare_digest(hash_secret(raw), stored_hash)


def generate_api_key() -> tuple[str, str, str]:
    """Generate a new kiosk API key.

    Returns (raw_key, key_prefix, key_hash). Store only prefix and hash.
    """
    raw_key = f"ayul_k_{secrets.token_urlsafe(32)}"
    return raw_key, raw_key[:14], hash_secret(raw_key)


def generate_qr_token() -> tuple[str, str]:
    """Generate a cryptographically secure opaque QR claim token.

    Returns (raw_token, token_hash). Never store or log raw_token.
    """
    raw_token = secrets.token_urlsafe(32)
    return raw_token, hash_secret(raw_token)


def canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize a dictionary deterministically for SHA-256 checksumming."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    """Return the SHA-256 hex digest of raw bytes."""
    return hashlib.sha256(data).hexdigest()
