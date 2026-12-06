"""Small pure helpers: time, decimals, canonical hashing."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json


def parse_time(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("naive timestamp")
    return parsed.astimezone(timezone.utc)


def iso(value: datetime) -> str:
    current = value.astimezone(timezone.utc).replace(microsecond=0)
    return current.strftime("%Y-%m-%dT%H:%M:%SZ")


def decimal_or_none(value) -> Decimal | None:
    """Parse a measurement. Blank, bool, and non-finite input are unknown."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    text = str(value).strip()
    if text == "":
        return None
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError):
        return None
    if not parsed.is_finite():
        return None
    return parsed


def dec_str(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value, "f")


def as_decimal(value: str | None) -> Decimal | None:
    if value is None:
        return None
    return Decimal(value)


def dumps(payload: object) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def asset_key(chain: str, address: str) -> str:
    chain_text = chain.strip().lower()
    address_text = address.strip()
    if address_text.startswith("0x") or address_text.startswith("0X"):
        address_text = "0x" + address_text[2:].lower()
    return f"{chain_text}:{address_text}"


def max_decimal(*values: Decimal | None) -> Decimal | None:
    present = [value for value in values if value is not None]
    if not present:
        return None
    return max(present)
