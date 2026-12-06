"""Normalized local store.

Observations are inserted in batches. The latest listing per asset is maintained
on write. Cursors advance in the same transaction as the rows they acknowledge.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading

from meridian.errors import CursorRegression, RecordError, SchemaError
from meridian.models import Record
from meridian.storage.blobs import encode_payload
from meridian.util import (
    as_decimal,
    asset_key,
    dec_str,
    decimal_or_none,
    dumps,
    iso,
    max_decimal,
    parse_time,
    sha256_bytes,
)

SCHEMA_VERSION = 2

SCHEMA = """
CREATE TABLE payloads (
    sha256 TEXT PRIMARY KEY,
    body BLOB NOT NULL
);

CREATE TABLE observations (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    lane TEXT NOT NULL,
    external_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    asset_key TEXT,
    payload_sha256 TEXT NOT NULL,
    UNIQUE (source, external_id)
);
CREATE INDEX ix_obs_asset_time ON observations(asset_key, observed_at);

CREATE TABLE cursors (
    source TEXT NOT NULL,
    lane TEXT NOT NULL,
    position TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source, lane)
);

CREATE TABLE listings (
    observation_id INTEGER PRIMARY KEY REFERENCES observations(id),
    asset_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    chain TEXT NOT NULL,
    address TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    market_cap TEXT,
    price TEXT,
    liquidity TEXT,
    volume_1h TEXT,
    holders TEXT,
    created_at TEXT,
    high_cap TEXT,
    pool_state TEXT NOT NULL,
    safety_json TEXT NOT NULL,
    late INTEGER NOT NULL,
    missed INTEGER NOT NULL
);
CREATE INDEX ix_listings_asset_time ON listings(asset_key, observed_at, observation_id);

CREATE TABLE asset_latest (
    asset_key TEXT PRIMARY KEY,
    observation_id INTEGER NOT NULL,
    observed_at TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    chain TEXT NOT NULL,
    address TEXT NOT NULL,
    market_cap TEXT,
    price TEXT,
    liquidity TEXT,
    volume_1h TEXT,
    holders TEXT,
    created_at TEXT,
    high_cap TEXT,
    pool_state TEXT NOT NULL,
    safety_json TEXT NOT NULL
);

CREATE TABLE mentions (
    observation_id INTEGER PRIMARY KEY REFERENCES observations(id),
    asset_key TEXT NOT NULL,
    account TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    text_sha256 TEXT NOT NULL
);
CREATE INDEX ix_mentions_asset_time ON mentions(asset_key, observed_at);

CREATE TABLE wallet_events (
    observation_id INTEGER PRIMARY KEY REFERENCES observations(id),
    wallet TEXT NOT NULL,
    asset_key TEXT NOT NULL,
    side TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    amount_usd TEXT
);
CREATE INDEX ix_wallet ON wallet_events(wallet, observed_at);

CREATE TABLE news_items (
    observation_id INTEGER PRIMARY KEY REFERENCES observations(id),
    project_key TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    url TEXT NOT NULL,
    observed_at TEXT NOT NULL
);

CREATE TABLE enrolments (
    asset_key TEXT PRIMARY KEY,
    cohort_day TEXT NOT NULL,
    enrolled_at TEXT NOT NULL,
    observation_id INTEGER NOT NULL,
    role TEXT NOT NULL,
    reason TEXT NOT NULL,
    market_cap TEXT,
    liquidity TEXT,
    age_days TEXT
);
CREATE INDEX ix_enrol_day ON enrolments(cohort_day, role);

CREATE TABLE labels (
    asset_key TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    state TEXT NOT NULL,
    reason TEXT NOT NULL,
    computed_at TEXT NOT NULL,
    PRIMARY KEY (asset_key, endpoint)
);

CREATE TABLE heat_cache (
    asset_key TEXT PRIMARY KEY,
    as_of TEXT NOT NULL,
    score TEXT,
    coverage TEXT NOT NULL,
    qualified INTEGER NOT NULL,
    reasons_json TEXT NOT NULL,
    flags_json TEXT NOT NULL,
    components_json TEXT NOT NULL,
    listing_observation_id INTEGER NOT NULL
);

CREATE TABLE cards (
    card_id TEXT PRIMARY KEY,
    priority INTEGER NOT NULL,
    kind TEXT NOT NULL,
    asset_key TEXT,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX ix_cards_order ON cards(priority, card_id);

CREATE TABLE review_events (
    id INTEGER PRIMARY KEY,
    card_id TEXT NOT NULL,
    state TEXT NOT NULL,
    note TEXT NOT NULL,
    at TEXT NOT NULL
);

CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    snapshot_sha256 TEXT,
    audit_json TEXT NOT NULL
);

CREATE TABLE gaps (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    source TEXT NOT NULL,
    code TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE TABLE budget_ledger (
    day TEXT NOT NULL,
    source TEXT NOT NULL,
    spent INTEGER NOT NULL,
    PRIMARY KEY (day, source)
);
"""

POOL_STATES = {"measured", "no_pool", "bonding_curve", "unknown"}
SIDES = {"buy", "sell", "transfer"}
CARD_STATES = {"inbox", "in_review", "accepted", "rejected", "needs_evidence"}


def _flag(value) -> int:
    return 1 if value is True else 0


def _text(payload: dict, key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise RecordError(f"missing_{key}")
    return value.strip()


def _optional_decimal(payload: dict, key: str):
    if key not in payload or payload[key] is None or payload[key] == "":
        return None
    parsed = decimal_or_none(payload[key])
    if parsed is None:
        raise RecordError(f"invalid_{key}")
    return parsed


def _next_day(day: str) -> str:
    from datetime import datetime, timedelta
    current = datetime.strptime(day, "%Y-%m-%d")
    return (current + timedelta(days=1)).strftime("%Y-%m-%d")


def _optional_int(payload: dict, key: str):
    parsed = _optional_decimal(payload, key)
    if parsed is None:
        return None
    if parsed != parsed.to_integral_value():
        raise RecordError(f"{key}_not_integral")
    return parsed


class Store:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        self._migrate()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _migrate(self) -> None:
        version = self.conn.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            self.conn.executescript(SCHEMA)
            self.conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        elif version != SCHEMA_VERSION:
            raise SchemaError(f"unsupported schema version {version}")

    @contextmanager
    def transaction(self):
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield
            except BaseException:
                self.conn.rollback()
                raise
            else:
                self.conn.commit()

    def get_cursor(self, source: str, lane: str) -> str | None:
        with self.transaction():
            row = self.conn.execute(
                "SELECT position FROM cursors WHERE source=? AND lane=?",
                (source, lane),
            ).fetchone()
        return None if row is None else row["position"]

    def spent_on(self, day: str, source: str) -> int:
        with self.transaction():
            row = self.conn.execute(
                "SELECT spent FROM budget_ledger WHERE day=? AND source=?",
                (day, source),
            ).fetchone()
        return 0 if row is None else int(row["spent"])

    def apply_page(
        self,
        records: tuple[Record, ...] | list[Record],
        *,
        source: str,
        lane: str,
        next_position: str | None,
        day: str,
        spent: int,
        at: str,
    ) -> dict:
        with self.transaction():
            inserted, touched = self._insert_records(records)
            self._advance_cursor(source, lane, next_position, at)
            if spent:
                self._add_spend(day, source, spent)
            return {"inserted": inserted, "touched": touched}

    def add_spend_only(self, day: str, source: str, spent: int) -> None:
        if spent <= 0:
            return
        with self.transaction():
            self._add_spend(day, source, spent)

    def _add_spend(self, day: str, source: str, spent: int) -> None:
        self.conn.execute(
            """
            INSERT INTO budget_ledger(day, source, spent) VALUES (?, ?, ?)
            ON CONFLICT(day, source) DO UPDATE SET spent = spent + excluded.spent
            """,
            (day, source, spent),
        )

    def _advance_cursor(self, source: str, lane: str, next_position: str | None, at: str) -> None:
        if next_position is None:
            return
        current = self.conn.execute(
            "SELECT position FROM cursors WHERE source=? AND lane=?",
            (source, lane),
        ).fetchone()
        if current is not None and next_position < current["position"]:
            raise CursorRegression(f"{source}/{lane}: {next_position} < {current['position']}")
        self.conn.execute(
            """
            INSERT INTO cursors(source, lane, position, updated_at) VALUES (?, ?, ?, ?)
            ON CONFLICT(source, lane) DO UPDATE SET position=excluded.position, updated_at=excluded.updated_at
            """,
            (source, lane, next_position, at),
        )

    def _insert_records(self, records) -> tuple[int, set[str]]:
        inserted = 0
        touched: set[str] = set()
        for record in records:
            stored, asset = self._insert_one(record)
            if not stored:
                continue
            inserted += 1
            if asset:
                touched.add(asset)
        return inserted, touched

    def _insert_one(self, record: Record) -> tuple[bool, str | None]:
        observed = iso(parse_time(record.observed_at))
        digest = self._put_payload(record.payload)
        before = self.conn.total_changes
        cursor = self.conn.execute(
            """
            INSERT OR IGNORE INTO observations(
                source, lane, external_id, kind, observed_at, asset_key, payload_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (record.source, record.lane, record.external_id, record.kind, observed, None, digest),
        )
        if self.conn.total_changes == before:
            return False, None
        observation_id = cursor.lastrowid
        asset = self._insert_kind(observation_id, record, observed)
        if asset is not None:
            self.conn.execute(
                "UPDATE observations SET asset_key=? WHERE id=?",
                (asset, observation_id),
            )
        return True, asset

    def _put_payload(self, payload: dict) -> str:
        digest, raw = encode_payload(payload)
        self.conn.execute("INSERT OR IGNORE INTO payloads(sha256, body) VALUES (?, ?)", (digest, raw))
        return digest

    def payload_count(self) -> int:
        with self.transaction():
            return int(self.conn.execute("SELECT COUNT(*) FROM payloads").fetchone()[0])

    def corrupt_payload(self, digest: str, body: bytes) -> None:
        """Test hook. A published reader never needs this."""
        with self.transaction():
            self.conn.execute("UPDATE payloads SET body=? WHERE sha256=?", (body, digest))

    def _insert_kind(self, observation_id: int, record: Record, observed: str) -> str | None:
        kind = record.kind
        payload = record.payload
        if kind == "listing":
            return self._insert_listing(observation_id, payload, observed)
        if kind == "mention":
            return self._insert_mention(observation_id, payload, observed)
        if kind == "wallet":
            return self._insert_wallet(observation_id, payload, observed)
        if kind == "news":
            self._insert_news(observation_id, payload, observed)
            return None
        raise RecordError(f"unknown_kind:{kind}")

    def _listing_asset(self, payload: dict) -> tuple[str, str, str]:
        chain = _text(payload, "chain").lower()
        address = _text(payload, "address")
        return chain, address, asset_key(chain, address)

    def _insert_listing(self, observation_id: int, payload: dict, observed: str) -> str:
        chain, address, key = self._listing_asset(payload)
        symbol = _text(payload, "symbol")
        name = _text(payload, "name")
        pool_state = _text(payload, "pool_state")
        if pool_state not in POOL_STATES:
            raise RecordError("invalid_pool_state")
        safety = payload.get("safety", None)
        if not isinstance(safety, dict):
            raise RecordError("missing_safety")
        created = payload.get("created_at")
        created_at = iso(parse_time(created)) if created else None
        market_cap = _optional_decimal(payload, "market_cap")
        high_cap = _optional_decimal(payload, "high_cap")
        holders = _optional_int(payload, "holders")
        row = {
            "observation_id": observation_id,
            "asset_key": key,
            "symbol": symbol,
            "name": name,
            "chain": chain,
            "address": address if not address.lower().startswith("0x") else "0x" + address[2:].lower(),
            "observed_at": observed,
            "market_cap": dec_str(market_cap),
            "price": dec_str(_optional_decimal(payload, "price")),
            "liquidity": dec_str(_optional_decimal(payload, "liquidity")),
            "volume_1h": dec_str(_optional_decimal(payload, "volume_1h")),
            "holders": dec_str(holders),
            "created_at": created_at,
            "high_cap": dec_str(max_decimal(high_cap, market_cap)),
            "pool_state": pool_state,
            "safety_json": dumps(safety),
            "late": _flag(payload.get("late")),
            "missed": _flag(payload.get("missed")),
        }
        self.conn.execute(
            """
            INSERT INTO listings(
                observation_id, asset_key, symbol, name, chain, address, observed_at,
                market_cap, price, liquidity, volume_1h, holders, created_at, high_cap,
                pool_state, safety_json, late, missed
            ) VALUES (
                :observation_id, :asset_key, :symbol, :name, :chain, :address, :observed_at,
                :market_cap, :price, :liquidity, :volume_1h, :holders, :created_at, :high_cap,
                :pool_state, :safety_json, :late, :missed
            )
            """,
            row,
        )
        self._fold_latest(row)
        return key

    def _fold_latest(self, row: dict) -> None:
        current = self.conn.execute(
            "SELECT * FROM asset_latest WHERE asset_key=?",
            (row["asset_key"],),
        ).fetchone()
        incoming_high = max_decimal(as_decimal(row["high_cap"]), as_decimal(row["market_cap"]))
        if current is None:
            high = incoming_high
            replace = True
        else:
            current_high = as_decimal(current["high_cap"])
            newer = (row["observed_at"], row["observation_id"]) > (
                current["observed_at"],
                current["observation_id"],
            )
            high = max_decimal(current_high, incoming_high)
            replace = newer
        high_text = dec_str(high)
        if current is None or replace:
            self.conn.execute(
                """
                INSERT INTO asset_latest(
                    asset_key, observation_id, observed_at, symbol, name, chain, address,
                    market_cap, price, liquidity, volume_1h, holders, created_at, high_cap,
                    pool_state, safety_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asset_key) DO UPDATE SET
                    observation_id=excluded.observation_id,
                    observed_at=excluded.observed_at,
                    symbol=excluded.symbol,
                    name=excluded.name,
                    chain=excluded.chain,
                    address=excluded.address,
                    market_cap=excluded.market_cap,
                    price=excluded.price,
                    liquidity=excluded.liquidity,
                    volume_1h=excluded.volume_1h,
                    holders=excluded.holders,
                    created_at=excluded.created_at,
                    high_cap=excluded.high_cap,
                    pool_state=excluded.pool_state,
                    safety_json=excluded.safety_json
                """,
                (
                    row["asset_key"], row["observation_id"], row["observed_at"], row["symbol"],
                    row["name"], row["chain"], row["address"], row["market_cap"], row["price"],
                    row["liquidity"], row["volume_1h"], row["holders"], row["created_at"],
                    high_text, row["pool_state"], row["safety_json"],
                ),
            )
        elif high_text != current["high_cap"]:
            self.conn.execute(
                "UPDATE asset_latest SET high_cap=? WHERE asset_key=?",
                (high_text, row["asset_key"]),
            )

    def _insert_mention(self, observation_id: int, payload: dict, observed: str) -> str:
        _chain, _address, key = self._listing_asset(payload)
        account = _text(payload, "account")
        text = payload.get("text", "")
        if not isinstance(text, str):
            raise RecordError("invalid_text")
        self.conn.execute(
            """
            INSERT INTO mentions(observation_id, asset_key, account, observed_at, text_sha256)
            VALUES (?, ?, ?, ?, ?)
            """,
            (observation_id, key, account, observed, sha256_bytes(text.encode("utf-8"))),
        )
        return key

    def _insert_wallet(self, observation_id: int, payload: dict, observed: str) -> str:
        _chain, _address, key = self._listing_asset(payload)
        wallet = _text(payload, "wallet")
        side = _text(payload, "side")
        if side not in SIDES:
            raise RecordError("invalid_side")
        self.conn.execute(
            """
            INSERT INTO wallet_events(observation_id, wallet, asset_key, side, observed_at, amount_usd)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (observation_id, wallet, key, side, observed, dec_str(_optional_decimal(payload, "amount_usd"))),
        )
        return key

    def _insert_news(self, observation_id: int, payload: dict, observed: str) -> None:
        self.conn.execute(
            """
            INSERT INTO news_items(observation_id, project_key, title, summary, url, observed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                observation_id,
                _text(payload, "project_key"),
                _text(payload, "title"),
                str(payload.get("summary") or ""),
                str(payload.get("url") or ""),
                observed,
            ),
        )

    def data_clock(self) -> str | None:
        with self.transaction():
            row = self.conn.execute("SELECT MAX(observed_at) AS clock FROM observations").fetchone()
        return None if row is None else row["clock"]

    def observation_bounds(self) -> tuple[int, int]:
        with self.transaction():
            row = self.conn.execute("SELECT COUNT(*) AS n, COALESCE(MAX(id), 0) AS max_id FROM observations").fetchone()
        return int(row["n"]), int(row["max_id"])

    def identity_prefix(self, max_id: int | None = None) -> dict:
        """Hash of immutable observation ids up to max_id, and payload integrity for that prefix."""
        with self.transaction():
            if max_id is None:
                max_id = int(self.conn.execute("SELECT COALESCE(MAX(id), 0) FROM observations").fetchone()[0])
            digest_state = __import__("hashlib").sha256()
            count = 0
            bad_blobs: list[int] = []
            rows = self.conn.execute(
                """
                SELECT observations.id, observations.payload_sha256, payloads.body
                FROM observations
                LEFT JOIN payloads ON payloads.sha256 = observations.payload_sha256
                WHERE observations.id<=?
                ORDER BY observations.id
                """,
                (max_id,),
            )
            for row in rows:
                count += 1
                payload_sha = row["payload_sha256"]
                body = row["body"]
                if body is None or sha256_bytes(body) != payload_sha:
                    bad_blobs.append(int(row["id"]))
                digest_state.update(f"{row['id']}:{payload_sha}\n".encode("utf-8"))
        return {
            "max_id": max_id,
            "count": count,
            "root": digest_state.hexdigest(),
            "bad_blobs": bad_blobs,
        }

    def listings(self) -> list[dict]:
        return self._rows("SELECT * FROM listings ORDER BY observation_id")

    def latest(self) -> list[dict]:
        return self._rows("SELECT * FROM asset_latest ORDER BY asset_key")

    def mentions(self) -> list[dict]:
        return self._rows("SELECT * FROM mentions ORDER BY observation_id")

    def mention_count(self, asset_key: str, start_exclusive: str, end_inclusive: str) -> int:
        with self.transaction():
            row = self.conn.execute(
                """
                SELECT COUNT(*) AS n FROM mentions
                WHERE asset_key=? AND observed_at>? AND observed_at<=?
                """,
                (asset_key, start_exclusive, end_inclusive),
            ).fetchone()
        return int(row["n"])

    def listing_count(self, asset_key: str, start_exclusive: str, end_inclusive: str) -> int:
        with self.transaction():
            row = self.conn.execute(
                """
                SELECT COUNT(*) AS n FROM listings
                WHERE asset_key=? AND observed_at>? AND observed_at<=?
                """,
                (asset_key, start_exclusive, end_inclusive),
            ).fetchone()
        return int(row["n"])

    def opening_price(self, asset_key: str, start_exclusive: str, end_inclusive: str) -> str | None:
        with self.transaction():
            row = self.conn.execute(
                """
                SELECT price FROM listings
                WHERE asset_key=? AND observed_at>? AND observed_at<=? AND price IS NOT NULL
                ORDER BY observed_at, observation_id
                LIMIT 1
                """,
                (asset_key, start_exclusive, end_inclusive),
            ).fetchone()
        if row is None:
            return None
        return row["price"]

    def first_listings(self) -> list[dict]:
        with self.transaction():
            rows = self.conn.execute(
                """
                SELECT * FROM (
                    SELECT listings.*,
                           ROW_NUMBER() OVER (
                               PARTITION BY asset_key
                               ORDER BY observed_at, observation_id
                           ) AS rn
                    FROM listings
                ) WHERE rn = 1
                ORDER BY observed_at, asset_key
                """
            ).fetchall()
        return [dict(row) for row in rows]

    def visits(self, asset_key_value: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM listings WHERE asset_key=? ORDER BY observed_at, observation_id",
            (asset_key_value,),
        )

    def enrolments(self) -> list[dict]:
        return self._rows("SELECT * FROM enrolments ORDER BY cohort_day, asset_key")

    def enrolment_map(self) -> dict[str, dict]:
        return {row["asset_key"]: row for row in self.enrolments()}

    def count_eligible(self, cohort_day: str) -> int:
        with self.transaction():
            row = self.conn.execute(
                "SELECT COUNT(*) AS n FROM enrolments WHERE cohort_day=? AND role='eligible'",
                (cohort_day,),
            ).fetchone()
        return int(row["n"])

    def clear_enrolments(self) -> None:
        self.conn.execute("DELETE FROM enrolments")

    def clear_labels(self) -> None:
        self.conn.execute("DELETE FROM labels")

    def count_on_day(self, table: str, asset_key: str, day: str) -> int:
        if table not in ("mentions", "wallet_events"):
            raise ValueError(table)
        with self.transaction():
            row = self.conn.execute(
                f"SELECT COUNT(*) AS n FROM {table} WHERE asset_key=? AND observed_at>=? AND observed_at<?",
                (asset_key, day + "T00:00:00Z", _next_day(day) + "T00:00:00Z"),
            ).fetchone()
        return int(row["n"])

    def insert_enrolment(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT OR IGNORE INTO enrolments(
                asset_key, cohort_day, enrolled_at, observation_id, role, reason,
                market_cap, liquidity, age_days
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["asset_key"], row["cohort_day"], row["enrolled_at"], row["observation_id"],
                row["role"], row["reason"], row["market_cap"], row["liquidity"], row["age_days"],
            ),
        )

    def upsert_label(self, asset: str, endpoint: str, state: str, reason: str, computed_at: str) -> None:
        self.conn.execute(
            """
            INSERT INTO labels(asset_key, endpoint, state, reason, computed_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(asset_key, endpoint) DO UPDATE SET
                state=excluded.state, reason=excluded.reason, computed_at=excluded.computed_at
            """,
            (asset, endpoint, state, reason, computed_at),
        )

    def labels(self) -> list[dict]:
        return self._rows("SELECT * FROM labels ORDER BY asset_key, endpoint")

    def upsert_heat(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO heat_cache(
                asset_key, as_of, score, coverage, qualified, reasons_json, flags_json,
                components_json, listing_observation_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asset_key) DO UPDATE SET
                as_of=excluded.as_of,
                score=excluded.score,
                coverage=excluded.coverage,
                qualified=excluded.qualified,
                reasons_json=excluded.reasons_json,
                flags_json=excluded.flags_json,
                components_json=excluded.components_json,
                listing_observation_id=excluded.listing_observation_id
            """,
            (
                row["asset_key"], row["as_of"], row["score"], row["coverage"], row["qualified"],
                row["reasons_json"], row["flags_json"], row["components_json"],
                row["listing_observation_id"],
            ),
        )

    def heat_rows(self) -> list[dict]:
        return self._rows("SELECT * FROM heat_cache ORDER BY asset_key")

    def upsert_card(self, card: dict) -> None:
        existing = self.conn.execute(
            "SELECT state FROM cards WHERE card_id=?",
            (card["card_id"],),
        ).fetchone()
        if existing is None:
            self.conn.execute(
                """
                INSERT INTO cards(card_id, priority, kind, asset_key, title, summary, state, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    card["card_id"], card["priority"], card["kind"], card.get("asset_key"),
                    card["title"], card["summary"], "inbox", card["created_at"],
                ),
            )
            return
        if existing["state"] == "inbox":
            self.conn.execute(
                """
                UPDATE cards SET priority=?, title=?, summary=? WHERE card_id=?
                """,
                (card["priority"], card["title"], card["summary"], card["card_id"]),
            )

    def cards(self, *, state: str | None = None, after_priority: int | None = None,
              after_id: str | None = None, limit: int = 50) -> list[dict]:
        clauses = []
        params: list = []
        if state is not None:
            clauses.append("state=?")
            params.append(state)
        if after_priority is not None and after_id is not None:
            clauses.append("(priority > ? OR (priority = ? AND card_id > ?))")
            params.extend([after_priority, after_priority, after_id])
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        params.append(limit)
        return self._rows(
            f"SELECT * FROM cards{where} ORDER BY priority, card_id LIMIT ?",
            tuple(params),
        )

    def set_card_state(self, card_id: str, state: str, note: str, at: str) -> None:
        if state not in CARD_STATES:
            raise ValueError(f"unknown card state {state}")
        with self.transaction():
            row = self.conn.execute("SELECT card_id FROM cards WHERE card_id=?", (card_id,)).fetchone()
            if row is None:
                raise KeyError(card_id)
            self.conn.execute("UPDATE cards SET state=? WHERE card_id=?", (state, card_id))
            self.conn.execute(
                "INSERT INTO review_events(card_id, state, note, at) VALUES (?, ?, ?, ?)",
                (card_id, state, note, at),
            )

    def review_events(self, card_id: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM review_events WHERE card_id=? ORDER BY id",
            (card_id,),
        )

    def wallet_events(self) -> list[dict]:
        return self._rows("SELECT * FROM wallet_events ORDER BY observed_at, observation_id")

    def news_items(self) -> list[dict]:
        return self._rows("SELECT * FROM news_items ORDER BY observed_at DESC, observation_id DESC")

    def unmatched_mentions(self) -> int:
        with self.transaction():
            row = self.conn.execute(
                """
                SELECT COUNT(*) AS n FROM mentions m
                LEFT JOIN asset_latest a ON a.asset_key = m.asset_key
                WHERE a.asset_key IS NULL
                """
            ).fetchone()
        return int(row["n"])

    def start_run(self, run_id: str, started_at: str) -> None:
        with self.transaction():
            self.conn.execute(
                "INSERT INTO runs(run_id, started_at, status, audit_json) VALUES (?, ?, 'running', '{}')",
                (run_id, started_at),
            )

    def finish_run(self, run_id: str, *, finished_at: str, status: str, snapshot_sha256: str | None, audit: dict) -> None:
        with self.transaction():
            self.conn.execute(
                """
                UPDATE runs SET finished_at=?, status=?, snapshot_sha256=?, audit_json=?
                WHERE run_id=?
                """,
                (finished_at, status, snapshot_sha256, dumps(audit), run_id),
            )

    def add_gaps(self, run_id: str, gaps: list[dict]) -> None:
        if not gaps:
            return
        with self.transaction():
            self.conn.executemany(
                "INSERT INTO gaps(run_id, source, code, detail) VALUES (?, ?, ?, ?)",
                [(run_id, gap["source"], gap["code"], gap["detail"]) for gap in gaps],
            )

    def gaps(self, run_id: str) -> list[dict]:
        return self._rows("SELECT * FROM gaps WHERE run_id=? ORDER BY id", (run_id,))

    def run(self, run_id: str) -> dict | None:
        rows = self._rows("SELECT * FROM runs WHERE run_id=?", (run_id,))
        return rows[0] if rows else None

    def _rows(self, sql: str, params: tuple = ()) -> list[dict]:
        with self.transaction():
            return [dict(row) for row in self.conn.execute(sql, params)]
