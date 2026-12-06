"""Reading list. Rebuilt from a trailing window on every run."""

from __future__ import annotations

from datetime import datetime, timedelta

from meridian.util import parse_time


def _seen(value: str) -> datetime:
    return parse_time(value)


def _inside(value: str, start: datetime, end: datetime) -> bool:
    seen = _seen(value)
    return start < seen <= end


def plan_reading_list(
    listings: list[dict],
    mentions: list[dict],
    wallets: list[dict],
    news: list[dict],
    as_of: datetime,
    *,
    lookback_days: int,
    min_types: int,
    list_limit: int,
) -> list[dict]:
    """Keep assets with a listing in the window, ranked by how many evidence types they have."""
    start = as_of - timedelta(days=lookback_days)
    by_asset: dict[str, list[dict]] = {}
    for row in listings:
        if _inside(row["observed_at"], start, as_of):
            by_asset.setdefault(row["asset_key"], []).append(row)
    mention_keys = {row["asset_key"] for row in mentions if _inside(row["observed_at"], start, as_of)}
    wallet_keys = {row["asset_key"] for row in wallets if _inside(row["observed_at"], start, as_of)}
    news_keys = {
        str(row["project_key"]).strip().lower()
        for row in news
        if _inside(row["observed_at"], start, as_of)
    }
    candidates = []
    thin = []
    for asset_key, prints in by_asset.items():
        prints.sort(key=lambda item: (item["observed_at"], item["observation_id"]))
        latest = prints[-1]
        symbol = str(latest.get("symbol", "")).strip().lower()
        types = 1
        if asset_key in mention_keys:
            types += 1
        if asset_key in wallet_keys:
            types += 1
        if symbol and symbol in news_keys:
            types += 1
        row = {
            "asset_key": asset_key,
            "cohort_day": as_of.date().isoformat(),
            "enrolled_at": latest["observed_at"],
            "observation_id": latest["observation_id"],
            "role": "thin_packet",
            "reason": f"types_{types}",
            "market_cap": latest.get("market_cap"),
            "liquidity": latest.get("liquidity"),
            "age_days": None,
            "_types": types,
            "_when": latest["observed_at"],
        }
        if types >= min_types:
            candidates.append(row)
        else:
            thin.append(row)
    # More evidence first. A tie keeps the newer listing, then the asset id.
    candidates.sort(key=lambda item: (-item["_types"], -_seen(item["_when"]).timestamp(), item["asset_key"]))
    planned = []
    for index, row in enumerate(candidates):
        if index < list_limit:
            row["role"] = "listed"
            row["reason"] = "packet_ready"
        else:
            row["role"] = "list_overflow"
            row["reason"] = "reading_list_full"
        planned.append(_public(row))
    planned.extend(_public(row) for row in thin)
    return planned


def _public(row: dict) -> dict:
    return {key: value for key, value in row.items() if not key.startswith("_")}
