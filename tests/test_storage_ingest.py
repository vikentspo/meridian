"""Batch writes, cursors, retries, budgets, and backpressure."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import tempfile
import threading
import time
import unittest
from pathlib import Path

from meridian.errors import RateLimited, RecordError, RetriesExhausted, SchemaError
from meridian.ingest.budget import Budget
from meridian.ingest.fixture import FixtureSource
from meridian.ingest.http_source import HttpResponse, HttpSource
from meridian.ingest.retry import RetryPolicy, call_with_retry
from meridian.ingest.runner import run_ingest
from meridian.models import Record
from meridian.storage.db import Store
from meridian.util import max_decimal


def _listing(ext, when, symbol, cap, **extra):
    payload = {
        "chain": "ethereum",
        "address": f"sample:{symbol.lower()}",
        "symbol": symbol,
        "name": symbol,
        "created_at": "2026-12-05T00:00:00Z",
        "market_cap": cap,
        "liquidity": "30000",
        "volume_1h": "1000",
        "holders": "100",
        "price": "1",
        "pool_state": "measured",
        "safety": {"disclosed": "yes"},
    }
    payload.update(extra)
    return Record("market", "listing", ext, "listing", when, payload)


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = Store(self.root / "db.sqlite")

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_batch_is_atomic_and_dedups_external_ids_and_blobs(self):
        first = _listing("mkt-0001", "2026-12-06T10:00:00Z", "ALFA", "100")
        same_payload = Record("market", "listing", "mkt-0002", "listing", "2026-12-06T11:00:00Z", dict(first.payload))
        applied = self.store.apply_page(
            [first, same_payload], source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=1, at="2026-12-06T12:00:00Z",
        )
        self.assertEqual(applied["inserted"], 2)
        again = self.store.apply_page(
            [first], source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        self.assertEqual(again["inserted"], 0)
        self.assertEqual(self.store.observation_bounds()[0], 2)
        self.assertEqual(self.store.payload_count(), 1)
        with self.assertRaises(RecordError):
            self.store.apply_page(
                [_listing("mkt-0009", "2026-12-06T12:00:00Z", "BAD", "nope")],
                source="market", lane="listing", next_position="mkt-0009",
                day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
            )
        self.assertEqual(self.store.get_cursor("market", "listing"), "mkt-0002")
        self.assertEqual(self.store.observation_bounds()[0], 2)

    def test_older_row_can_raise_the_high_without_replacing_the_latest_cap(self):
        self.store.apply_page(
            [_listing("mkt-0002", "2026-12-06T11:00:00Z", "ALFA", "100")],
            source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        self.store.apply_page(
            [_listing("mkt-0001", "2026-12-06T09:00:00Z", "ALFA", "150")],
            source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        latest = self.store.latest()[0]
        self.assertEqual(latest["market_cap"], "100")
        self.assertEqual(Decimal(latest["high_cap"]), Decimal("150"))
        self.assertEqual(max_decimal(Decimal("100"), Decimal("150")), Decimal("150"))

    def test_cursor_does_not_move_backwards(self):
        self.store.apply_page(
            [_listing("mkt-0002", "2026-12-06T11:00:00Z", "ALFA", "100")],
            source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        from meridian.errors import CursorRegression
        with self.assertRaises(CursorRegression):
            self.store.apply_page(
                [_listing("mkt-0001", "2026-12-06T09:00:00Z", "BETA", "100")],
                source="market", lane="listing", next_position="mkt-0001",
                day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
            )
        self.assertEqual(self.store.observation_bounds()[0], 1)

    def test_schema_mismatch_fails_closed(self):
        self.store.close()
        import sqlite3
        conn = sqlite3.connect(self.root / "db.sqlite")
        conn.execute("PRAGMA user_version = 9")
        conn.commit()
        conn.close()
        with self.assertRaises(SchemaError):
            Store(self.root / "db.sqlite")
        self.store = Store(self.root / "other.sqlite")

    def test_duplicate_payload_is_stored_once(self):
        self.store.apply_page(
            [
                _listing("mkt-0001", "2026-12-06T10:00:00Z", "ALFA", "100"),
                _listing("mkt-0002", "2026-12-06T11:00:00Z", "ALFA", "100"),
            ],
            source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        self.assertEqual(self.store.observation_bounds()[0], 2)
        self.assertEqual(self.store.payload_count(), 1)


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = Store(self.root / "db.sqlite")

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def _run(self, sources, budget, **kwargs):
        return run_ingest(
            self.store, sources, budget, day="2026-12-06",
            at=datetime(2026, 12, 6, tzinfo=timezone.utc),
            policy=kwargs.pop("policy", RetryPolicy(3, 0.01, 0.05)),
            queue_size=kwargs.pop("queue_size", 4),
            workers=kwargs.pop("workers", 2),
            sleep=kwargs.pop("sleep", lambda _seconds: None),
            jitter=lambda: 1.0,
            **kwargs,
        )

    def test_backpressure_stops_the_fetcher_until_the_writer_runs(self):
        source = FixtureSource(
            "market", "listing",
            tuple(_listing(f"mkt-{i:04d}", f"2026-12-06T10:{i:02d}:00Z", "ALFA", "100") for i in range(6)),
            page_size=1,
        )
        gate = threading.Event()
        box = {}

        def work():
            box["report"] = self._run([source], Budget({"market": 20}), queue_size=1, workers=1, writer_gate=gate)

        thread = threading.Thread(target=work)
        thread.start()
        deadline = time.time() + 2
        while source.fetch_calls < 2 and time.time() < deadline:
            time.sleep(0.01)
        time.sleep(0.05)
        try:
            self.assertEqual(source.fetch_calls, 2)
        finally:
            gate.set()
        thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box["report"].inserted, 6)
        self.assertEqual(source.fetch_calls, 6)

    def test_retries_transient_failures_and_stops_on_auth(self):
        sleeps = []

        class Flaky:
            name = "market"
            lane = "listing"
            def __init__(self):
                self.calls = 0
            def ready(self):
                return True
            def fetch(self, position):
                self.calls += 1
                if self.calls < 3:
                    raise RateLimited("429")
                return FixtureSource("market", "listing", tuple(), page_size=1).fetch(position)

        flaky = Flaky()
        report = self._run([flaky], Budget({"market": 10}), sleep=sleeps.append)
        self.assertEqual(flaky.calls, 3)
        self.assertEqual(sleeps, [0.01, 0.02])
        self.assertTrue(report.sources["market"].completed)
        self.assertEqual(self.store.spent_on("2026-12-06", "market"), 3)

        class Denied:
            name = "social"
            lane = "mention"
            calls = 0
            def ready(self):
                return True
            def fetch(self, position):
                self.calls += 1
                from meridian.errors import NotAuthorized
                raise NotAuthorized("401")

        denied = Denied()
        report = self._run([denied], Budget({"social": 10}))
        self.assertEqual(denied.calls, 1)
        self.assertEqual(report.sources["social"].gaps[0]["code"], "NotAuthorized")
        self.assertFalse(report.sources["social"].completed)

    def test_missing_credential_does_not_spend(self):
        source = HttpSource("http", "listing", "https://example.invalid", "", lambda url, headers: HttpResponse(200, b"{}"))
        report = self._run([source], Budget({"http": 5}))
        self.assertEqual(report.sources["http"].gaps[0]["code"], "missing_credential")
        self.assertEqual(self.store.spent_on("2026-12-06", "http"), 0)

    def test_budget_and_daily_ledger_resume(self):
        records = tuple(_listing(f"mkt-{i:04d}", f"2026-12-06T10:{i:02d}:00Z", "ALFA", "80000") for i in range(5))
        source = FixtureSource("market", "listing", records, page_size=1)
        first = self._run([source], Budget({"market": 2}))
        self.assertEqual(first.inserted, 2)
        self.assertFalse(first.sources["market"].completed)
        self.assertEqual(first.sources["market"].gaps[0]["code"], "budget")
        source2 = FixtureSource("market", "listing", records, page_size=1)
        second = self._run([source2], Budget({"market": 2}))
        self.assertEqual(second.inserted, 2)
        self.assertEqual(self.store.observation_bounds()[0], 4)
        source3 = FixtureSource("market", "listing", records, page_size=1)
        third = self._run([source3], Budget({"market": 2}))
        self.assertEqual(third.inserted, 1)
        self.assertTrue(third.sources["market"].completed)
        self.assertEqual(self.store.observation_bounds()[0], 5)

    def test_retry_helper_stops_on_fatal_and_exhausted(self):
        calls = {"n": 0}

        def boom():
            calls["n"] += 1
            raise RateLimited("429")

        with self.assertRaises(RetriesExhausted):
            call_with_retry(boom, RetryPolicy(2, 0.01, 0.05), sleep=lambda _s: None, jitter=lambda: 1)
        self.assertEqual(calls["n"], 2)

    def test_bad_page_does_not_apply_later_pages(self):
        good = _listing("mkt-0001", "2026-12-06T10:00:00Z", "ALFA", "80000")
        bad = _listing("mkt-0002", "2026-12-06T10:01:00Z", "ALFA", "80000", pool_state="nope")
        later = _listing("mkt-0003", "2026-12-06T10:02:00Z", "BETA", "80000")
        source = FixtureSource("market", "listing", (good, bad, later), page_size=1)
        report = self._run([source], Budget({"market": 10}))
        self.assertTrue(report.failed)
        self.assertEqual(self.store.observation_bounds()[0], 1)
        self.assertEqual(self.store.get_cursor("market", "listing"), "mkt-0001")

    def test_workers_one_still_reads_every_source(self):
        market = FixtureSource("market", "listing", (_listing("mkt-0001", "2026-12-06T10:00:00Z", "ALFA", "80000"),), 1)
        social = FixtureSource("social", "mention", (Record(
            "social", "mention", "soc-0001", "mention", "2026-12-06T10:00:00Z",
            {"chain": "ethereum", "address": "sample:alfa", "account": "sample:desk", "text": "hello"},
        ),), 1)
        report = self._run([market, social], Budget({"market": 5, "social": 5}), workers=1)
        self.assertEqual(report.inserted, 2)
        self.assertTrue(report.sources["market"].completed)
        self.assertTrue(report.sources["social"].completed)


class BudgetThreadTests(unittest.TestCase):
    def test_only_one_reservation_wins_the_last_unit(self):
        wins = 0
        for _ in range(50):
            budget = Budget({"market": 1})
            results = []

            def reserve():
                results.append(budget.try_reserve("market"))

            threads = [threading.Thread(target=reserve) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            wins += sum(1 for item in results if item)
        self.assertEqual(wins, 50)


if __name__ == "__main__":
    unittest.main()
