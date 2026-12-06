"""Stable review cards. Identity does not depend on page position."""

from __future__ import annotations

from meridian.derive.heat import Heat
from meridian.util import sha256_text


def card_id(kind: str, key: str) -> str:
    return sha256_text(f"{kind}|{key}")[:16]


def heat_cards(ranked: list[Heat], cap: int, created_at: str) -> list[dict]:
    chosen = [row for row in ranked if row.qualified][:cap]
    cards = []
    for row in chosen:
        score = "unscored" if row.score is None else f"{row.score}"
        flags = ", ".join(row.flags) if row.flags else "none"
        cards.append({
            "card_id": card_id("heat", row.asset_key),
            "priority": 2,
            "kind": "heat",
            "asset_key": row.asset_key,
            "title": f"{row.symbol} heat {score}",
            "summary": f"{row.name}. Coverage {row.coverage}. Flags: {flags}. Listing {row.observed_at}.",
            "created_at": created_at,
        })
    return cards


def cohort_cards(enrolments: list[dict], created_at: str) -> list[dict]:
    cards = []
    for row in enrolments:
        if row["role"] != "listed":
            continue
        cards.append({
            "card_id": card_id("cohort", row["asset_key"]),
            "priority": 1,
            "kind": "cohort",
            "asset_key": row["asset_key"],
            "title": f"Reading list {row['asset_key']}",
            "summary": f"Packet ready at {row['enrolled_at']}.",
            "created_at": created_at,
        })
    return cards


def risk_cards(labels: list[dict], created_at: str) -> list[dict]:
    cards = []
    for row in labels:
        if row["endpoint"] == "week_pace" and row["state"] == "quieter":
            cards.append({
                "card_id": card_id("pace", row["asset_key"]),
                "priority": 0,
                "kind": "pace",
                "asset_key": row["asset_key"],
                "title": f"Quieter week {row['asset_key']}",
                "summary": row["reason"],
                "created_at": created_at,
            })
    return cards


def news_cards(items: list[dict], created_at: str, cap: int = 30) -> list[dict]:
    cards = []
    for item in items[:cap]:
        cards.append({
            "card_id": card_id("news", str(item["observation_id"])),
            "priority": 3,
            "kind": "news",
            "asset_key": None,
            "title": item["title"],
            "summary": item["summary"] or item["url"],
            "created_at": created_at,
        })
    return cards
