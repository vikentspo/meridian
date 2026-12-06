"""Snapshot acceptance. History that no longer matches the seal is a blocker."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import json
from pathlib import Path

from meridian.storage.db import Store
from meridian.util import parse_time, sha256_bytes


@dataclass
class Acceptance:
    ok: bool
    blockers: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def accept(snapshot_path: Path, store: Store, now: datetime) -> Acceptance:
    path = Path(snapshot_path)
    blockers: list[str] = []
    warnings: list[str] = []
    sidecar = Path(str(path) + ".sha256")
    if not path.exists():
        return Acceptance(False, ["missing_snapshot"])
    raw = path.read_bytes()
    if not sidecar.exists():
        blockers.append("missing_digest")
    else:
        expected = sidecar.read_text(encoding="utf-8").strip()
        actual = sha256_bytes(raw)
        if expected != actual:
            blockers.append("digest_mismatch")
    try:
        document = json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError:
        return Acceptance(False, blockers + ["invalid_json"])
    identity = document.get("identity") or {}
    prefix = store.identity_prefix(int(identity.get("max_id") or 0))
    if prefix["count"] != identity.get("count") or prefix["root"] != identity.get("root"):
        blockers.append("history_rewritten")
    if prefix["bad_blobs"]:
        blockers.append("blob_mismatch")
    _count, current_max = store.observation_bounds()
    if current_max > int(identity.get("max_id") or 0):
        warnings.append("appended_since_seal")
    sealed = document.get("sealed_at")
    if not sealed or parse_time(sealed) > now:
        blockers.append("future_timestamp")
    status = document.get("status")
    if status == "failed":
        blockers.append("run_failed")
    elif status != "complete":
        warnings.append(f"status_{status}")
    for gap in document.get("gaps") or []:
        warnings.append(f"gap:{gap.get('code')}")
    for row in document.get("qualified") or []:
        if row.get("score") is None:
            blockers.append("qualified_without_score")
    return Acceptance(not blockers, blockers, warnings)
