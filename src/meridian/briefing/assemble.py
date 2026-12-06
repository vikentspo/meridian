"""Collect the tables the briefing renders. No network, no inferred zeros."""

from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal
import json

from meridian.derive.heat import rank_heat
from meridian.pipeline.run import _heats_from_cache
from meridian.storage.db import Store


def _wallet_rows(store: Store) -> list[dict]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for event in store.wallet_events():
        grouped[event["wallet"]].append(event)
    rows = []
    for wallet, events in sorted(grouped.items()):
        assets = Counter(event["asset_key"] for event in events)
        buys = sum(1 for event in events if event["side"] == "buy")
        sells = sum(1 for event in events if event["side"] == "sell")
        share = Decimal(max(assets.values())) / Decimal(len(events))
        rows.append({
            "wallet": wallet,
            "events": len(events),
            "assets": len(assets),
            "buys": buys,
            "sells": sells,
            "top_asset": assets.most_common(1)[0][0],
            "top_share": format(share, "f"),
            "concentrated": len(events) >= 4 and share >= Decimal("0.8"),
        })
    return rows


def assemble(store: Store, report, display: int) -> dict:
    ranked = rank_heat(_heats_from_cache(store))
    qualified = [row for row in ranked if row.qualified]
    held_back = [row for row in ranked if not row.qualified]
    labels: dict[str, dict[str, str]] = defaultdict(dict)
    for row in store.labels():
        labels[row["asset_key"]][row["endpoint"]] = f"{row['state']}:{row['reason']}"
    return {
        "run_id": report.run_id,
        "status": report.status,
        "started_at": report.started_at,
        "finished_at": report.finished_at,
        "data_clock": report.data_clock,
        "identity": report.identity,
        "snapshot_sha256": report.snapshot_sha256,
        "gaps": report.gaps,
        "stages": [stage.__dict__ for stage in report.stages],
        "inserted": report.inserted,
        "qualified": qualified[:display],
        "qualified_count": len(qualified),
        "held_back": held_back,
        "enrolments": store.enrolments(),
        "labels": dict(labels),
        "wallets": _wallet_rows(store),
        "news": store.news_items(),
        "cards": store.cards(state="inbox", limit=12),
        "unmatched_mentions": store.unmatched_mentions(),
    }


def component_text(components: dict) -> str:
    parts = []
    for name, value in components.items():
        parts.append(f"{name}={'—' if value is None else format(value, '.2f')}")
    return ", ".join(parts)


def loads_components(raw: str) -> dict:
    return json.loads(raw)
