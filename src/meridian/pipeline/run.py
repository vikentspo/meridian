"""Stage machine. A stage that does not start is named, and a failed write does not seal."""

from __future__ import annotations

from dataclasses import dataclass, field
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import time

from meridian import __version__
from meridian.config import Settings
from meridian.derive.handoff import cohort_cards, heat_cards, news_cards, risk_cards
from meridian.derive.heat import rank_heat, score_packet
from meridian.derive.labels import label_asset, week_counts
from meridian.derive.screen import plan_reading_list
from meridian.ingest.budget import Budget
from meridian.ingest.retry import RetryPolicy
from meridian.ingest.runner import IngestReport, run_ingest
from meridian.storage.db import Store
from meridian.util import as_decimal, dec_str, dumps, iso, parse_time, sha256_bytes


@dataclass
class Stage:
    name: str
    status: str
    seconds: float


@dataclass
class RunReport:
    run_id: str
    status: str
    started_at: str
    finished_at: str
    data_clock: str | None
    stages: list[Stage] = field(default_factory=list)
    gaps: list[dict] = field(default_factory=list)
    inserted: int = 0
    snapshot_path: Path | None = None
    snapshot_sha256: str | None = None
    identity: dict | None = None
    ingest: IngestReport | None = None


class Deadline:
    def __init__(self, seconds: float | None, clock=None):
        self._clock = clock or time.monotonic
        self._limit = None if seconds is None else self._clock() + seconds

    def expired(self) -> bool:
        return self._limit is not None and self._clock() >= self._limit


def _limits(store: Store, sources: list, settings: Settings, day: str) -> dict[str, int]:
    limits = {}
    for source in sources:
        spec = settings.budget_for(source.name)
        spent = store.spent_on(day, source.name)
        limits[source.name] = max(0, min(spec.run, spec.daily - spent))
    return limits


def refresh_heat(
    store: Store,
    settings: Settings,
    as_of: datetime,
    news_ready: bool,
    touched: set[str] | None,
    *,
    chain_ready: bool = False,
) -> list:
    latest = store.latest()
    cached = store.heat_rows()
    cached_ids = {row["asset_key"] for row in cached}
    as_of_text = iso(as_of)
    same_clock = bool(cached) and all(row["as_of"] == as_of_text for row in cached)
    if touched is not None and same_clock and news_ready == _cached_news_known(cached):
        keys = (set(touched) | ({row["asset_key"] for row in latest} - cached_ids))
    else:
        keys = {row["asset_key"] for row in latest}
    window_start = as_of - timedelta(days=settings.heat_lookback_days)
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in store.listings():
        seen = parse_time(row["observed_at"])
        if window_start < seen <= as_of:
            grouped[row["asset_key"]].append(row)
    news = store.news_items() if news_ready else None
    flows: dict[str, list[dict]] = defaultdict(list)
    if chain_ready:
        for row in store.wallet_events():
            seen = parse_time(row["observed_at"])
            if window_start < seen <= as_of:
                flows[row["asset_key"]].append(row)
    scored = []
    for row in latest:
        if row["asset_key"] not in keys:
            continue
        buys, sells = _flow_counts(flows.get(row["asset_key"], []) if chain_ready else None)
        scored.append(score_packet(
            row,
            as_of=as_of,
            window_listings=grouped.get(row["asset_key"], []),
            note_matched=_note_matched(news, row["symbol"], window_start, as_of),
            buy_count=buys,
            sell_count=sells,
            fresh_hours=settings.fresh_hours,
            points_fresh=settings.points_fresh,
            points_listed=settings.points_listed,
            points_note=settings.points_note,
            points_two_sided=settings.points_two_sided,
            points_one_sided=settings.points_one_sided,
        ))
    with store.transaction():
        for item in scored:
            store.upsert_heat(_heat_row(item, as_of_text))
    return scored


def _note_matched(news: list[dict] | None, symbol: str, start: datetime, end: datetime) -> bool | None:
    if news is None:
        return None
    wanted = symbol.strip().lower()
    return any(
        str(item["project_key"]).strip().lower() == wanted and start < parse_time(item["observed_at"]) <= end
        for item in news
    )


def _flow_counts(events: list[dict] | None) -> tuple[int | None, int | None]:
    if events is None:
        return None, None
    buys = sum(1 for row in events if row["side"] == "buy")
    sells = sum(1 for row in events if row["side"] == "sell")
    return buys, sells


def _cached_news_known(cached: list[dict]) -> bool:
    if not cached:
        return False
    import json
    return all("note_unknown" not in json.loads(row["flags_json"]) for row in cached)


def _heat_row(item, as_of_text: str) -> dict:
    return {
        "asset_key": item.asset_key,
        "as_of": as_of_text,
        "score": dec_str(item.score),
        "coverage": dec_str(item.coverage),
        "qualified": 1 if item.qualified else 0,
        "reasons_json": dumps(list(item.reasons)),
        "flags_json": dumps(list(item.flags)),
        "components_json": dumps({key: dec_str(value) for key, value in item.components.items()}),
        "listing_observation_id": item.listing_observation_id,
    }


def _source_ready(ingest: IngestReport | None, name: str) -> bool:
    if ingest is None or name not in ingest.sources:
        return False
    source = ingest.sources[name]
    return source.completed and not source.gaps


def execute(
    store: Store,
    sources: list,
    settings: Settings,
    *,
    run_id: str,
    now: datetime | None = None,
    clock=None,
    sleep=None,
    jitter=None,
    writer_gate=None,
) -> RunReport:
    now = now or datetime.now(timezone.utc)
    started = iso(now)
    store.start_run(run_id, started)
    deadline = Deadline(settings.deadline_seconds, clock)
    stages: list[Stage] = []
    ingest: IngestReport | None = None
    try:
        ingest = _stage(stages, "ingest", deadline, lambda: run_ingest(
            store,
            sources,
            Budget(_limits(store, sources, settings, started[:10])),
            day=started[:10],
            at=now,
            policy=RetryPolicy(settings.retry_attempts, settings.retry_base_seconds, settings.retry_max_seconds),
            queue_size=settings.queue_size,
            workers=settings.workers,
            sleep=sleep,
            jitter=jitter,
            writer_gate=writer_gate,
            expired=deadline.expired,
        ))
        if ingest is not None and not ingest.failed:
            _stage(stages, "screen", deadline, lambda: _screen(store, settings, _as_of(store, now)))
            _stage(stages, "label", deadline, lambda: _label(store, _as_of(store, now)))
            _stage(stages, "heat", deadline, lambda: refresh_heat(
                store, settings, _as_of(store, now), _source_ready(ingest, "news"), ingest.touched,
                chain_ready=_source_ready(ingest, "chain"),
            ))
            _stage(stages, "handoff", deadline, lambda: _handoff(store, settings, started))
        else:
            for name in ("screen", "label", "heat", "handoff"):
                stages.append(Stage(name, "not_started_write_failure" if ingest and ingest.failed else "not_started_deadline", 0))
        report = _finish(store, settings, run_id, started, now, stages, ingest)
        return report
    except Exception:
        finished = iso(datetime.now(timezone.utc))
        store.finish_run(
            run_id,
            finished_at=finished,
            status="failed",
            snapshot_sha256=None,
            audit={"stages": [stage.__dict__ for stage in stages], "error": "uncaught"},
        )
        raise


def _stage(stages: list[Stage], name: str, deadline: Deadline, fn):
    if deadline.expired():
        stages.append(Stage(name, "not_started_deadline", 0))
        return None
    started = time.perf_counter()
    try:
        result = fn()
    except Exception:
        stages.append(Stage(name, "failed", round(time.perf_counter() - started, 6)))
        raise
    stages.append(Stage(name, "completed", round(time.perf_counter() - started, 6)))
    return result


def _screen(store: Store, settings: Settings, as_of: datetime) -> int:
    planned = plan_reading_list(
        store.listings(),
        store.mentions(),
        store.wallet_events(),
        store.news_items(),
        as_of,
        lookback_days=settings.screen_lookback_days,
        min_types=settings.min_evidence_types,
        list_limit=settings.reading_list_limit,
    )
    with store.transaction():
        store.clear_enrolments()
        for row in planned:
            store.insert_enrolment(row)
    return len(planned)


def _label(store: Store, as_of: datetime) -> int:
    listings = store.listings()
    planned = []
    for enrolment in store.enrolments():
        if enrolment["role"] != "listed":
            continue
        current, previous = week_counts(listings, enrolment["asset_key"], as_of)
        for endpoint, state, reason in label_asset(current, previous):
            planned.append((enrolment["asset_key"], endpoint, state, reason))
    stamped = iso(as_of)
    with store.transaction():
        store.clear_labels()
        for asset, endpoint, state, reason in planned:
            store.upsert_label(asset, endpoint, state, reason, stamped)
    return len(planned)


def _handoff(store: Store, settings: Settings, created_at: str) -> int:
    ranked = rank_heat(_heats_from_cache(store))
    cards = []
    cards.extend(risk_cards(store.labels(), created_at))
    cards.extend(cohort_cards(store.enrolments(), created_at))
    cards.extend(heat_cards(ranked, settings.heat_card_cap, created_at))
    cards.extend(news_cards(store.news_items(), created_at))
    with store.transaction():
        for card in cards:
            store.upsert_card(card)
    return len(cards)


def _heats_from_cache(store: Store):
    from decimal import Decimal
    import json
    heats = []
    latest = {row["asset_key"]: row for row in store.latest()}
    for row in store.heat_rows():
        base = latest.get(row["asset_key"], {})
        components = {key: (None if value is None else Decimal(value)) for key, value in json.loads(row["components_json"]).items()}
        from meridian.derive.heat import Heat
        heats.append(Heat(
            asset_key=row["asset_key"],
            symbol=base.get("symbol", row["asset_key"]),
            name=base.get("name", ""),
            score=None if row["score"] is None else Decimal(row["score"]),
            coverage=Decimal(row["coverage"]),
            qualified=bool(row["qualified"]),
            reasons=tuple(json.loads(row["reasons_json"])),
            flags=tuple(json.loads(row["flags_json"])),
            components=components,
            listing_observation_id=int(row["listing_observation_id"]),
            observed_at=base.get("observed_at", ""),
            market_cap=as_decimal(base.get("market_cap")),
            liquidity=as_decimal(base.get("liquidity")),
            price=as_decimal(base.get("price")),
        ))
    return heats


def _as_of(store: Store, now: datetime) -> datetime:
    clock = store.data_clock()
    if clock is None:
        return now
    return parse_time(clock)


def _finish(store, settings: Settings, run_id: str, started: str, now: datetime, stages: list[Stage], ingest: IngestReport | None) -> RunReport:
    gaps = [] if ingest is None else [
        {"source": gap["source"], "code": gap["code"], "detail": gap["detail"]}
        for gap in ingest.gaps
    ]
    for stage in stages:
        if stage.status == "not_started_deadline":
            gaps.append({"source": "pipeline", "code": "deadline", "detail": stage.name})
    failed = bool(ingest and ingest.failed) or any(stage.status == "failed" for stage in stages)
    if failed:
        status = "failed"
    elif gaps:
        status = "partial"
    else:
        status = "complete"
    store.add_gaps(run_id, gaps)
    identity = store.identity_prefix()
    finished = iso(datetime.now(timezone.utc))
    snapshot_path = None
    snapshot_sha = None
    if status != "failed" and not identity["bad_blobs"]:
        snapshot_path, snapshot_sha = _seal(store, settings, run_id, status, started, finished, now, stages, gaps, identity)
    audit = {
        "version": __version__,
        "status": status,
        "stages": [stage.__dict__ for stage in stages],
        "gaps": gaps,
        "inserted": 0 if ingest is None else ingest.inserted,
        "identity": {key: identity[key] for key in ("max_id", "count", "root")},
        "bad_blobs": identity["bad_blobs"],
    }
    store.finish_run(run_id, finished_at=finished, status=status, snapshot_sha256=snapshot_sha, audit=audit)
    return RunReport(
        run_id=run_id,
        status=status,
        started_at=started,
        finished_at=finished,
        data_clock=store.data_clock(),
        stages=stages,
        gaps=gaps,
        inserted=0 if ingest is None else ingest.inserted,
        snapshot_path=snapshot_path,
        snapshot_sha256=snapshot_sha,
        identity=audit["identity"],
        ingest=ingest,
    )


def _seal(store, settings, run_id, status, started, finished, now, stages, gaps, identity) -> tuple[Path, str]:
    qualified = []
    for row in store.heat_rows():
        if not row["qualified"]:
            continue
        qualified.append({"asset_key": row["asset_key"], "score": row["score"], "coverage": row["coverage"]})
    roles: dict[str, int] = {}
    for row in store.enrolments():
        roles[row["role"]] = roles.get(row["role"], 0) + 1
    document = {
        "schema": "meridian.snapshot.v1",
        "version": __version__,
        "run_id": run_id,
        "status": status,
        "started_at": started,
        "sealed_at": finished,
        "data_clock": store.data_clock(),
        "wall_clock": iso(now),
        "stages": [stage.__dict__ for stage in stages],
        "gaps": gaps,
        "identity": {key: identity[key] for key in ("max_id", "count", "root")},
        "qualified": qualified,
        "cohort_roles": roles,
        "unmatched_mentions": store.unmatched_mentions(),
    }
    raw = dumps(document).encode("utf-8")
    digest = sha256_bytes(raw)
    settings.snapshot_dir.mkdir(parents=True, exist_ok=True)
    path = settings.snapshot_dir / f"{run_id}.json"
    temporary = path.with_suffix(".json.tmp")
    temporary.write_bytes(raw)
    os.replace(temporary, path)
    Path(str(path) + ".sha256").write_text(digest + "\n", encoding="utf-8")
    return path, digest
