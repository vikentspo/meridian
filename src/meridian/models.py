"""Records that cross the ingest boundary. Storage columns are derived from these."""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Record:
    source: str
    lane: str
    external_id: str
    kind: str
    observed_at: str
    payload: dict

    def to_json(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_json(data: dict) -> "Record":
        return Record(
            source=data["source"],
            lane=data["lane"],
            external_id=data["external_id"],
            kind=data["kind"],
            observed_at=data["observed_at"],
            payload=dict(data["payload"]),
        )


@dataclass(frozen=True)
class Page:
    records: tuple[Record, ...]
    next_position: str | None
    done: bool
