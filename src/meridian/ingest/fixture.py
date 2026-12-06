"""Deterministic source over an in-memory record list. No network."""

from __future__ import annotations

from dataclasses import dataclass, field
import threading

from meridian.models import Page, Record


@dataclass
class FixtureSource:
    name: str
    lane: str
    records: tuple[Record, ...]
    page_size: int = 50
    ready_flag: bool = True
    fetch_calls: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def ready(self) -> bool:
        return self.ready_flag

    def fetch(self, position: str | None) -> Page:
        with self._lock:
            self.fetch_calls += 1
        pending = [row for row in self.records if position is None or row.external_id > position]
        page = tuple(pending[: self.page_size])
        if not page:
            return Page((), position, True)
        done = len(pending) <= self.page_size
        return Page(page, page[-1].external_id, done)


def group_sources(records: list[Record], page_size: int) -> list[FixtureSource]:
    grouped: dict[tuple[str, str], list[Record]] = {}
    for record in records:
        grouped.setdefault((record.source, record.lane), []).append(record)
    sources = []
    for (name, lane), rows in sorted(grouped.items()):
        ordered = tuple(sorted(rows, key=lambda row: row.external_id))
        sources.append(FixtureSource(name, lane, ordered, page_size=page_size))
    return sources
