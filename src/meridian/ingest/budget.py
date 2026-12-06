"""Per-run request ceilings on top of a durable daily ledger."""

from __future__ import annotations

from dataclasses import dataclass
import threading


@dataclass
class BudgetDecision:
    allowed: bool
    remaining_run: int
    remaining_daily: int


class Budget:
    """In-process reservations. The ledger is updated only when a page commits."""

    def __init__(self, limits: dict[str, int]):
        self._remaining = dict(limits)
        self._lock = threading.Lock()
        self.reserved = {name: 0 for name in limits}

    def try_reserve(self, source: str) -> bool:
        with self._lock:
            left = self._remaining.get(source, 0)
            if left <= 0:
                return False
            self._remaining[source] = left - 1
            self.reserved[source] = self.reserved.get(source, 0) + 1
            return True

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._remaining)
