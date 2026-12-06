"""Microbenchmark of the storage hot path.

Compares three ways to persist N listings and then resolve the latest listing
per asset:

1. one JSON file per listing, then a full directory scan
2. SQLite with one transaction per listing
3. SQLite with 200-row transactions and an asset_latest row maintained on write

This is not an end-to-end claim about any other system. Run it again on the
machine you want to quote.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import tempfile
import time

from meridian.models import Record
from meridian.storage.db import Store
from meridian.util import dumps, iso


def hardware() -> dict:
    cpu = "unknown"
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    memory = "unknown"
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        memory = meminfo.read_text(encoding="utf-8", errors="replace").splitlines()[0]
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "meminfo": memory,
    }


def make_records(count: int, assets: int) -> list[Record]:
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    records = []
    for index in range(count):
        asset = index % assets
        records.append(Record(
            source="market",
            lane="listing",
            external_id=f"mkt-{index:08d}",
            kind="listing",
            observed_at=iso(origin + timedelta(seconds=index)),
            payload={
                "chain": "ethereum",
                "address": f"sample:asset-{asset}",
                "symbol": f"A{asset}",
                "name": f"Asset {asset}",
                "created_at": "2025-01-01T00:00:00Z",
                "market_cap": str(50_000 + index),
                "liquidity": "30000",
                "volume_1h": "1000",
                "holders": "100",
                "price": "1",
                "pool_state": "measured",
                "safety": {"disclosed": "yes"},
            },
        ))
    return records


def _median(samples: list[float]) -> float:
    return statistics.median(samples)


def _json_round(records: list[Record], root: Path) -> dict:
    folder = root / "json"
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    started = time.perf_counter()
    for record in records:
        (folder / f"{record.external_id}.json").write_text(dumps(record.to_json()), encoding="utf-8")
    write_s = time.perf_counter() - started
    started = time.perf_counter()
    latest: dict[str, str] = {}
    for path in folder.iterdir():
        document = json.loads(path.read_text(encoding="utf-8"))
        observed = document["observed_at"]
        address = document["payload"]["address"]
        current = latest.get(address)
        if current is None or observed > current:
            latest[address] = observed
    read_s = time.perf_counter() - started
    return {"write_s": write_s, "read_s": read_s, "assets": len(latest)}


def _sqlite_round(records: list[Record], root: Path, batch: int) -> dict:
    db_path = root / f"batch-{batch}.sqlite"
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(db_path) + suffix)
        if candidate.exists():
            candidate.unlink()
    store = Store(db_path)
    try:
        started = time.perf_counter()
        for offset in range(0, len(records), batch):
            chunk = records[offset:offset + batch]
            store.apply_page(
                chunk,
                source="market",
                lane="listing",
                next_position=chunk[-1].external_id,
                day="2026-01-01",
                spent=0,
                at="2026-01-01T00:00:00Z",
            )
        write_s = time.perf_counter() - started
        started = time.perf_counter()
        latest = store.latest()
        latest_s = time.perf_counter() - started
        started = time.perf_counter()
        history = store.listings()
        folded: dict[str, tuple] = {}
        for row in history:
            current = folded.get(row["asset_key"])
            marker = (row["observed_at"], row["observation_id"])
            if current is None or marker > current:
                folded[row["asset_key"]] = marker
        rescan_s = time.perf_counter() - started
    finally:
        store.close()
    return {
        "write_s": write_s,
        "read_latest_s": latest_s,
        "rescan_s": rescan_s,
        "assets": len(latest),
        "listing_rows": len(history),
    }


def run_bench(count: int, assets: int, repeats: int) -> dict:
    records = make_records(count, assets)
    arms = {"json_files": [], "sqlite_row": [], "sqlite_batch": []}
    with tempfile.TemporaryDirectory(prefix="meridian-bench-") as temporary:
        root = Path(temporary)
        for _ in range(repeats):
            arms["json_files"].append(_json_round(records, root))
            arms["sqlite_row"].append(_sqlite_round(records, root, 1))
            arms["sqlite_batch"].append(_sqlite_round(records, root, 200))
    def summarize(rows: list[dict], *keys: str) -> dict:
        return {key: round(_median([row[key] for row in rows]), 6) for key in keys}
    json_summary = summarize(arms["json_files"], "write_s", "read_s")
    row_summary = summarize(arms["sqlite_row"], "write_s", "read_latest_s", "rescan_s")
    batch_summary = summarize(arms["sqlite_batch"], "write_s", "read_latest_s", "rescan_s")
    json_total = json_summary["write_s"] + json_summary["read_s"]
    batch_total = batch_summary["write_s"] + batch_summary["read_latest_s"]
    return {
        "method": "median of repeats. JSON writes one file per listing and scans the directory. sqlite_row commits each listing, including its payload bytes. sqlite_batch commits 200 listings per transaction into the same database and then reads asset_latest. SQLite uses WAL and synchronous=NORMAL. JSON writes are not fsynced.",
        "n": count,
        "assets": assets,
        "repeats": repeats,
        "hardware": hardware(),
        "json_files": json_summary,
        "sqlite_row": row_summary,
        "sqlite_batch": batch_summary,
        "batch_rows_per_s": round(count / batch_summary["write_s"], 1) if batch_summary["write_s"] else None,
        "json_over_batch_write_plus_read": round(json_total / batch_total, 2) if batch_total else None,
        "row_over_batch_write": round(row_summary["write_s"] / batch_summary["write_s"], 2) if batch_summary["write_s"] else None,
        "rescan_over_latest_read": round(batch_summary["rescan_s"] / batch_summary["read_latest_s"], 2) if batch_summary["read_latest_s"] else None,
    }
