"""Point checklist for the trailing heat window.

Each measured piece adds its points. A piece that was not measured adds nothing
and stays unknown. A confirmed absence adds zero. No measured pieces means no score.

The three pieces, over the trailing 10 days up to the data clock:
- listing_points: 45 if the latest listing in the window is within 36 hours,
  otherwise 20 if any listing falls in the window
- note_points: 35 when a news row's project key matches the symbol, otherwise 0
  when the news lane finished
- flow_points: 20 when the window has both a buy and a sell, 8 when it has only
  one side. No wallet rows is unknown, not a one-sided reading

A row is qualified when a listing falls inside the window. Unknown notes or
flows stay visible and do not by themselves remove the row.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

from meridian.util import as_decimal, parse_time

COMPONENT_NAMES = ("listing_points", "note_points", "flow_points")


@dataclass(frozen=True)
class Heat:
    asset_key: str
    symbol: str
    name: str
    score: Decimal | None
    coverage: Decimal
    qualified: bool
    reasons: tuple[str, ...]
    flags: tuple[str, ...]
    components: dict[str, Decimal | None]
    listing_observation_id: int
    observed_at: str
    market_cap: Decimal | None
    liquidity: Decimal | None
    price: Decimal | None


def _quantize(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def score_packet(
    latest: dict,
    *,
    as_of: datetime,
    window_listings: list[dict],
    note_matched: bool | None,
    buy_count: int | None,
    sell_count: int | None,
    fresh_hours: int,
    points_fresh: int,
    points_listed: int,
    points_note: int,
    points_two_sided: int,
    points_one_sided: int,
) -> Heat:
    components: dict[str, Decimal | None] = {name: None for name in COMPONENT_NAMES}
    fresh_cutoff = as_of - timedelta(hours=fresh_hours)
    if window_listings:
        newest = max(window_listings, key=lambda row: (row["observed_at"], row["observation_id"]))
        seen = parse_time(newest["observed_at"])
        points = points_fresh if seen >= fresh_cutoff else points_listed
        components["listing_points"] = Decimal(points)
    if note_matched is not None:
        components["note_points"] = Decimal(points_note if note_matched else 0)
    if buy_count is not None and sell_count is not None and (buy_count + sell_count) > 0:
        both = buy_count > 0 and sell_count > 0
        components["flow_points"] = Decimal(points_two_sided if both else points_one_sided)

    known = [value for value in components.values() if value is not None]
    coverage = _quantize(Decimal(len(known)) / Decimal(len(COMPONENT_NAMES)))
    score = _quantize(sum(known, Decimal(0))) if known else None

    flags: list[str] = []
    if note_matched is None:
        flags.append("note_unknown")
    if buy_count is None or sell_count is None or (buy_count + sell_count) == 0:
        flags.append("flow_unknown")

    reasons: list[str] = []
    if score is None:
        reasons.append("no_measured_components")
    if components["listing_points"] is None:
        reasons.append("no_recent_listing")

    return Heat(
        asset_key=latest["asset_key"],
        symbol=latest["symbol"],
        name=latest["name"],
        score=score,
        coverage=coverage,
        qualified=not reasons,
        reasons=tuple(reasons),
        flags=tuple(flags),
        components=components,
        listing_observation_id=int(latest["observation_id"]),
        observed_at=latest["observed_at"],
        market_cap=as_decimal(latest.get("market_cap")),
        liquidity=as_decimal(latest.get("liquidity")),
        price=as_decimal(latest.get("price")),
    )


def rank_heat(rows: list[Heat]) -> list[Heat]:
    return sorted(
        rows,
        key=lambda row: (
            0 if row.qualified else 1,
            -(row.score or Decimal("-1")),
            -row.coverage,
            row.asset_key,
        ),
    )
