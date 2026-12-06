"""TOML settings. Paths are relative to the process working directory."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tomllib


@dataclass(frozen=True)
class BudgetSpec:
    run: int
    daily: int


@dataclass(frozen=True)
class Settings:
    storage_path: Path
    snapshot_dir: Path
    workers: int
    queue_size: int
    page_size: int
    deadline_seconds: float | None
    screen_lookback_days: int
    min_evidence_types: int
    reading_list_limit: int
    heat_lookback_days: int
    fresh_hours: int
    points_fresh: int
    points_listed: int
    points_note: int
    points_two_sided: int
    points_one_sided: int
    heat_card_cap: int
    handoff_display: int
    budgets: dict[str, BudgetSpec]
    sample: bool
    fixture_path: Path | None
    retry_attempts: int
    retry_base_seconds: float
    retry_max_seconds: float
    http_enabled: bool
    http_base_url: str
    http_token_env: str

    def budget_for(self, source: str) -> BudgetSpec:
        spec = self.budgets.get(source)
        if spec is None:
            return BudgetSpec(run=0, daily=0)
        return spec


def make_settings(root: Path, **overrides) -> Settings:
    """Settings that keep all files under `root`. Tests and the demo share this."""
    values = dict(
        storage_path=root / "meridian.sqlite",
        snapshot_dir=root / "snapshots",
        workers=4,
        queue_size=2,
        page_size=8,
        deadline_seconds=30.0,
        screen_lookback_days=21,
        min_evidence_types=3,
        reading_list_limit=7,
        heat_lookback_days=10,
        fresh_hours=36,
        points_fresh=45,
        points_listed=20,
        points_note=35,
        points_two_sided=20,
        points_one_sided=8,
        heat_card_cap=12,
        handoff_display=6,
        budgets={
            name: BudgetSpec(run=500, daily=5000)
            for name in ("market", "social", "chain", "news", "http")
        },
        sample=True,
        fixture_path=None,
        retry_attempts=3,
        retry_base_seconds=0.2,
        retry_max_seconds=2.0,
        http_enabled=False,
        http_base_url="https://example.invalid/market",
        http_token_env="MERIDIAN_MARKET_TOKEN",
    )
    values.update(overrides)
    return Settings(**values)


def _budget(table: dict, name: str) -> BudgetSpec:
    block = table.get(name, {})
    return BudgetSpec(run=int(block.get("run", 0)), daily=int(block.get("daily", 0)))


def load_settings(path: Path) -> Settings:
    data = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    storage = data.get("storage", {})
    pipeline = data.get("pipeline", {})
    screen = data.get("screen", {})
    heat = data.get("heat", {})
    run = data.get("run", {})
    retry = data.get("retry", {})
    http = data.get("http", {})
    budgets = data.get("budgets", {})
    fixture = run.get("fixture_path") or ""
    deadline = pipeline.get("deadline_seconds", 30)
    return Settings(
        storage_path=Path(storage.get("path", "var/meridian.sqlite")),
        snapshot_dir=Path(storage.get("snapshot_dir", "var/snapshots")),
        workers=int(pipeline.get("workers", 4)),
        queue_size=int(pipeline.get("queue_size", 2)),
        page_size=int(pipeline.get("page_size", 50)),
        deadline_seconds=None if deadline is None else float(deadline),
        screen_lookback_days=int(screen.get("lookback_days", 21)),
        min_evidence_types=int(screen.get("min_evidence_types", 3)),
        reading_list_limit=int(screen.get("reading_list_limit", 7)),
        heat_lookback_days=int(heat.get("lookback_days", 10)),
        fresh_hours=int(heat.get("fresh_hours", 36)),
        points_fresh=int(heat.get("points_fresh", 45)),
        points_listed=int(heat.get("points_listed", 20)),
        points_note=int(heat.get("points_note", 35)),
        points_two_sided=int(heat.get("points_two_sided", 20)),
        points_one_sided=int(heat.get("points_one_sided", 8)),
        heat_card_cap=int(heat.get("card_cap", 12)),
        handoff_display=int(heat.get("display", 6)),
        budgets={name: _budget(budgets, name) for name in ("market", "social", "chain", "news", "http")},
        sample=bool(run.get("sample", True)),
        fixture_path=Path(fixture) if fixture else None,
        retry_attempts=int(retry.get("attempts", 3)),
        retry_base_seconds=float(retry.get("base_seconds", 0.2)),
        retry_max_seconds=float(retry.get("max_seconds", 5)),
        http_enabled=bool(http.get("enabled", False)),
        http_base_url=str(http.get("base_url", "https://example.invalid/market")),
        http_token_env=str(http.get("token_env", "MERIDIAN_MARKET_TOKEN")),
    )
