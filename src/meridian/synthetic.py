"""Fixed synthetic market used by the demo and the end-to-end test.

Addresses look like `sample:nwrd` on purpose. They are not chain addresses.
The data clock is the time of the latest sample observation.
"""

from __future__ import annotations

import json
from pathlib import Path

from meridian.models import Record

DISCLOSED = {"disclosed": "yes"}
SAMPLE_NOW = "2026-12-06T12:00:00Z"


def _listing(number: int, when: str, symbol: str, name: str, **fields) -> Record:
    payload = {
        "chain": "ethereum",
        "address": f"sample:{symbol.lower()}",
        "symbol": symbol,
        "name": name,
        "created_at": "2026-11-01T00:00:00Z",
        "pool_state": "measured",
        "safety": DISCLOSED,
        "volume_1h": "8000",
        "holders": "10",
        "price": "1",
        "market_cap": "100000",
        "liquidity": "1000",
    }
    payload.update(fields)
    return Record("market", "listing", f"mkt-{number:04d}", "listing", when, payload)


def _mention(number: int, when: str, symbol: str, account: str, text: str) -> Record:
    return Record(
        "social", "mention", f"soc-{number:04d}", "mention", when,
        {"chain": "ethereum", "address": f"sample:{symbol.lower()}", "account": account, "text": text},
    )


def _wallet(number: int, when: str, wallet: str, symbol: str, side: str, amount: str) -> Record:
    return Record(
        "chain", "wallet", f"chn-{number:04d}", "wallet", when,
        {
            "chain": "ethereum",
            "address": f"sample:{symbol.lower()}",
            "wallet": wallet,
            "side": side,
            "amount_usd": amount,
        },
    )


def _news(number: int, when: str, project: str, title: str, summary: str) -> Record:
    return Record(
        "news", "item", f"nws-{number:04d}", "news", when,
        {
            "project_key": project,
            "title": title,
            "summary": summary,
            "url": f"https://example.invalid/notes/{project}",
        },
    )


def generate() -> list[Record]:
    """A 21-day evidence packet, with a shorter window used only for heat."""
    records: list[Record] = [
        _listing(1, "2026-12-01T12:00:00Z", "NWRD", "Northwind", market_cap="180000"),
        _listing(2, "2026-12-06T10:00:00Z", "NWRD", "Northwind", market_cap="220000"),
        _listing(3, "2026-11-28T12:00:00Z", "KEEL", "Keel", market_cap="70000"),
        _listing(4, "2026-12-05T12:00:00Z", "KEEL", "Keel", market_cap="74000"),
        _listing(5, "2026-11-24T12:00:00Z", "DROP", "Dropframe", market_cap="50000"),
        _listing(6, "2026-11-26T12:00:00Z", "DROP", "Dropframe", market_cap="52000"),
        _listing(7, "2026-12-02T12:00:00Z", "DROP", "Dropframe", market_cap="48000"),
        _listing(8, "2026-11-25T12:00:00Z", "BOTH", "Bothwell", market_cap="90000"),
        _listing(9, "2026-12-03T12:00:00Z", "BOTH", "Bothwell", market_cap="110000"),
        _listing(10, "2026-12-06T09:00:00Z", "BOTH", "Bothwell", market_cap="130000"),
        _listing(11, "2026-11-18T12:00:00Z", "STALE", "Staleprint", market_cap="40000"),
        _listing(12, "2026-12-04T12:00:00Z", "AGED", "Agednote", market_cap="86000"),
        _listing(13, "2026-11-20T12:00:00Z", "PPLN", "Paperlane", market_cap="120000"),
        _listing(14, "2026-12-06T08:00:00Z", "PPLN", "Paperlane", market_cap="90000"),
        _listing(15, "2026-12-06T08:30:00Z", "BOLT", "Boltdesk", market_cap="60000"),
    ]
    mentions = [
        _mention(1, "2026-12-06T10:05:00Z", "NWRD", "sample:desk-a", "sample:desk-a notes Northwind"),
        _mention(2, "2026-12-05T12:10:00Z", "KEEL", "sample:desk-b", "sample:desk-b notes Keel"),
        _mention(3, "2026-12-02T12:10:00Z", "DROP", "sample:desk-c", "sample:desk-c notes Dropframe"),
        _mention(4, "2026-12-06T09:10:00Z", "BOTH", "sample:desk-d", "sample:desk-d notes Bothwell"),
        _mention(5, "2026-11-18T12:10:00Z", "STALE", "sample:desk-e", "sample:desk-e notes Staleprint"),
        _mention(6, "2026-12-04T12:10:00Z", "AGED", "sample:desk-f", "sample:desk-f notes Agednote"),
    ]
    wallets = [
        _wallet(1, "2026-12-06T10:10:00Z", "sample:wallet:desk-1", "NWRD", "buy", "500"),
        _wallet(2, "2026-12-05T12:20:00Z", "sample:wallet:desk-1", "KEEL", "sell", "200"),
        _wallet(3, "2026-12-02T12:20:00Z", "sample:wallet:desk-1", "DROP", "buy", "150"),
        _wallet(4, "2026-12-06T09:20:00Z", "sample:wallet:desk-1", "BOTH", "sell", "80"),
        _wallet(5, "2026-12-06T09:30:00Z", "sample:wallet:desk-3", "BOTH", "buy", "90"),
        _wallet(6, "2026-11-18T12:20:00Z", "sample:wallet:desk-3", "STALE", "buy", "40"),
        _wallet(7, "2026-12-04T12:20:00Z", "sample:wallet:desk-3", "AGED", "buy", "70"),
        _wallet(8, "2026-12-06T08:40:00Z", "sample:wallet:desk-2", "BOLT", "buy", "10"),
        _wallet(9, "2026-12-06T08:50:00Z", "sample:wallet:desk-2", "BOLT", "buy", "10"),
        _wallet(10, "2026-12-06T09:00:00Z", "sample:wallet:desk-2", "BOLT", "buy", "12"),
        _wallet(11, "2026-12-06T09:10:00Z", "sample:wallet:desk-2", "BOLT", "buy", "11"),
    ]
    news = [
        _news(1, "2026-12-06T11:20:00Z", "nwrd", "Northwind publishes a reading note", "A sample note linked to the symbol."),
        _news(2, "2026-12-06T11:30:00Z", "both", "Bothwell adds a project note", "A sample note linked to the symbol."),
        _news(3, "2026-12-04T18:00:00Z", "aged", "Agednote files a project note", "A sample note linked to the symbol."),
        _news(4, "2026-12-06T11:50:00Z", "desk", "Sample desk closes the packet", "This row sets the sample data clock. It matches no symbol."),
    ]
    return records + mentions + wallets + news


def dump_jsonl(path: Path, records: list[Record] | None = None) -> None:
    rows = records if records is not None else generate()
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(row.to_json(), sort_keys=True, ensure_ascii=False) for row in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def load_jsonl(path: Path) -> list[Record]:
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            records.append(Record.from_json(json.loads(line)))
    return records
