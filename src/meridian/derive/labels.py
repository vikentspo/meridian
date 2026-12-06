"""Week-over-week print counts for names on the reading list.

`busier`, `quieter`, `started`, and `level` are measured from listing counts.
`unknown` means neither ISO week contains a print. It is not stored as a flat week.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from meridian.util import parse_time

ENDPOINTS = ("week_pace",)


def week_starts(as_of: datetime) -> tuple[datetime, datetime]:
    """Monday 00:00 UTC of the previous ISO week, then of the current one."""
    moment = as_of.astimezone(timezone.utc)
    monday = moment.date() - timedelta(days=moment.weekday())
    current = datetime(monday.year, monday.month, monday.day, tzinfo=timezone.utc)
    return current - timedelta(days=7), current


def week_counts(listings: list[dict], asset_key: str, as_of: datetime) -> tuple[int, int]:
    previous_start, current_start = week_starts(as_of)
    previous = 0
    current = 0
    for row in listings:
        if row["asset_key"] != asset_key:
            continue
        seen = parse_time(row["observed_at"])
        if seen > as_of:
            continue
        if current_start <= seen <= as_of:
            current += 1
        elif previous_start <= seen < current_start:
            previous += 1
    return current, previous


def label_pace(current_week: int, previous_week: int) -> tuple[str, str]:
    if current_week < 0 or previous_week < 0:
        return "unknown", "counts_missing"
    if current_week == 0 and previous_week == 0:
        return "unknown", "no_prints_either_week"
    if previous_week == 0:
        return "started", "first_week"
    if current_week > previous_week:
        return "busier", "more_prints"
    if current_week < previous_week:
        return "quieter", "fewer_prints"
    return "level", "same_print_count"


def label_asset(current_week: int, previous_week: int) -> list[tuple[str, str, str]]:
    state, reason = label_pace(current_week, previous_week)
    return [("week_pace", state, reason)]
