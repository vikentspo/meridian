"""Payload bytes are stored in SQLite. The digest is the identity, not a file path."""

from __future__ import annotations

from meridian.util import dumps, sha256_bytes


def encode_payload(payload: dict) -> tuple[str, bytes]:
    raw = dumps(payload).encode("utf-8")
    return sha256_bytes(raw), raw
