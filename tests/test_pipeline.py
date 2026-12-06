"""Enrolment, incremental heat, handoff identity, and sealed snapshots."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from meridian.briefing.render import render_html
from meridian.cli import run_demo
from meridian.config import make_settings
from meridian.derive.heat import score_packet
from meridian.derive.screen import plan_reading_list
from meridian.ingest.fixture import group_sources
from meridian.models import Record
from meridian.ops.accept import accept
from meridian.pipeline.run import execute, refresh_heat
from meridian.storage.blobs import encode_payload
from meridian.storage.db import Store
from meridian.synthetic import SAMPLE_NOW, generate
from meridian.util import parse_time, sha256_bytes


def _listing(ext, when, symbol, cap="80000", liq="30000", price="1.00", volume="5000"):
    return Record(
        "market", "listing", ext, "listing", when,
        {
            "chain": "ethereum",
            "address": f"sample:{symbol}",
            "symbol": symbol.upper(),
            "name": symbol,
            "created_at": "2026-11-01T00:00:00Z",
            "market_cap": cap,
            "liquidity": liq,
            "volume_1h": volume,
            "holders": "10",
            "price": price,
            "pool_state": "measured",
            "safety": {"disclosed": "yes"},
        },
    )


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.settings = make_settings(self.root, retry_base_seconds=0.01, retry_max_seconds=0.05)
        self.store = Store(self.settings.storage_path)
        self.now = parse_time(SAMPLE_NOW)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def _packet(self, symbol, when, mention=True, wallet=True, tag=None):
        tag = tag or symbol
        rows = [_listing(f"mkt-{tag}", when, symbol)]
        if mention:
            rows.append(Record("social", "mention", f"soc-{tag}", "mention", when, {
                "chain": "ethereum", "address": f"sample:{symbol}", "account": "sample:desk-a", "text": symbol,
            }))
        if wallet:
            rows.append(Record("chain", "wallet", f"chn-{tag}", "wallet", when, {
                "chain": "ethereum", "address": f"sample:{symbol}", "wallet": "sample:wallet:desk-1",
                "side": "buy", "amount_usd": "10",
            }))
        return rows

    def test_reading_list_is_rebuilt(self):
        records = self._packet("wide", "2026-12-06T09:00:00Z") + self._packet("tight", "2026-12-06T10:00:00Z")
        settings = make_settings(self.root, reading_list_limit=1, retry_base_seconds=0.01)
        report = execute(
            self.store, group_sources(records, 10), settings,
            run_id="board-1", now=self.now,
        )
        self.assertEqual(report.status, "complete")
        roles = {row["asset_key"]: row["reason"] for row in self.store.enrolments()}
        self.assertEqual(roles["ethereum:sample:tight"], "packet_ready")
        self.assertEqual(roles["ethereum:sample:wide"], "reading_list_full")
        execute(self.store, group_sources(records, 10), settings, run_id="board-2", now=self.now)
        again = {row["asset_key"]: row["reason"] for row in self.store.enrolments()}
        self.assertEqual(roles, again)
        extra = self._packet("narrow", "2026-12-06T08:00:00Z", tag="zzzz") + [
            Record("news", "item", "nws-narrow", "news", "2026-12-06T08:05:00Z", {
                "project_key": "narrow", "title": "Narrow note", "summary": "linked",
                "url": "https://example.invalid/notes/narrow",
            }),
        ]
        execute(self.store, group_sources(records + extra, 10), settings, run_id="board-3", now=self.now)
        roles = {row["asset_key"]: row["reason"] for row in self.store.enrolments()}
        self.assertEqual(roles["ethereum:sample:narrow"], "packet_ready")
        self.assertEqual(roles["ethereum:sample:tight"], "reading_list_full")

    def test_status_complete_without_extra_sources(self):
        records = [_listing("mkt-0001", "2026-12-06T09:00:00Z", "aaaa")]
        report = execute(
            self.store, group_sources(records, 10), self.settings, run_id="one", now=self.now,
        )
        self.assertEqual(report.status, "complete")
        self.assertIsNotNone(report.snapshot_path)

    def test_incremental_heat_leaves_untouched_assets_alone(self):
        records = [
            _listing("mkt-0001", "2026-12-06T09:00:00Z", "alfa", cap="100000", liq="40000"),
            _listing("mkt-0002", "2026-12-06T09:00:00Z", "beta", cap="120000", liq="40000"),
        ]
        notes = [
            Record("news", "item", "nws-0001", "news", "2026-12-06T09:30:00Z", {
                "project_key": "other", "title": "Other", "summary": "unlinked",
                "url": "https://example.invalid/notes/other",
            }),
        ]
        execute(
            self.store, group_sources(records + notes, 10), self.settings,
            run_id="heat-1", now=self.now,
        )
        before = {row["asset_key"]: row["components_json"] for row in self.store.heat_rows()}
        extra = Record("news", "item", "nws-0002", "news", "2026-12-06T09:30:00Z", {
            "project_key": "alfa", "title": "Alfa note", "summary": "linked",
            "url": "https://example.invalid/notes/alfa",
        })
        self.store.apply_page(
            [extra], source="news", lane="item", next_position="nws-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        as_of = parse_time(self.store.data_clock())
        refresh_heat(
            self.store, self.settings, as_of,
            True, {"ethereum:sample:alfa"}, chain_ready=False,
        )
        after = {row["asset_key"]: row["components_json"] for row in self.store.heat_rows()}
        self.assertNotEqual(before["ethereum:sample:alfa"], after["ethereum:sample:alfa"])
        self.assertEqual(before["ethereum:sample:beta"], after["ethereum:sample:beta"])
        latest = {row["asset_key"]: row for row in self.store.latest()}
        window_start = as_of - timedelta(days=self.settings.heat_lookback_days)
        prints = [
            row for row in self.store.listings()
            if row["asset_key"] == "ethereum:sample:beta"
            and window_start < parse_time(row["observed_at"]) <= as_of
        ]
        expected = score_packet(
            latest["ethereum:sample:beta"],
            as_of=as_of,
            window_listings=prints,
            note_matched=False,
            buy_count=None,
            sell_count=None,
            fresh_hours=self.settings.fresh_hours,
            points_fresh=self.settings.points_fresh,
            points_listed=self.settings.points_listed,
            points_note=self.settings.points_note,
            points_two_sided=self.settings.points_two_sided,
            points_one_sided=self.settings.points_one_sided,
        )
        cached = json.loads(after["ethereum:sample:beta"])
        got = None if cached["note_points"] is None else Decimal(cached["note_points"])
        self.assertEqual(got, expected.components["note_points"])

    def test_deadline_names_the_stages_it_skips(self):
        clock = lambda: 5  # noqa: E731
        settings = make_settings(self.root, deadline_seconds=0)
        report = execute(
            self.store, group_sources([_listing("mkt-0001", "2026-12-06T09:00:00Z", "aaaa")], 10),
            settings, run_id="late", now=self.now, clock=clock,
        )
        self.assertEqual(report.status, "partial")
        self.assertEqual(report.stages[0].status, "not_started_deadline")
        self.assertTrue(any(gap["code"] == "deadline" for gap in report.gaps))
        self.assertEqual(self.store.observation_bounds()[0], 0)

    def test_card_identity_survives_a_rerun_and_keyset_pages(self):
        records = [
            _listing("mkt-0001", "2026-12-06T09:00:00Z", "aaaa", cap="100000", price="1.00"),
            _listing("mkt-0002", "2026-12-06T10:00:00Z", "aaaa", cap="100000", price="1.02"),
        ]
        execute(self.store, group_sources(records, 10), self.settings, run_id="card-1", now=self.now)
        inbox = self.store.cards(state="inbox", limit=10)
        self.assertGreaterEqual(len(inbox), 1)
        chosen = inbox[0]
        self.store.set_card_state(chosen["card_id"], "accepted", "reviewed", "2026-12-06T12:00:00Z")
        execute(self.store, group_sources(records, 10), self.settings, run_id="card-2", now=self.now)
        again = {row["card_id"]: row for row in self.store.cards(limit=20)}
        self.assertEqual(again[chosen["card_id"]]["state"], "accepted")
        self.assertEqual(len(self.store.review_events(chosen["card_id"])), 1)
        page = self.store.cards(state="inbox", limit=1)
        if page:
            nxt = self.store.cards(state="inbox", after_priority=page[0]["priority"], after_id=page[0]["card_id"], limit=10)
            ids = [page[0]["card_id"]] + [row["card_id"] for row in nxt]
            self.assertEqual(len(ids), len(set(ids)))
        with self.assertRaises(KeyError):
            self.store.set_card_state("missing", "accepted", "", "2026-12-06T12:00:00Z")

    def test_snapshot_detects_rewrites_and_allows_appends(self):
        records = [_listing("mkt-0001", "2026-12-06T09:00:00Z", "aaaa", cap="100000")]
        report = execute(self.store, group_sources(records, 10), self.settings, run_id="seal", now=self.now)
        verdict = accept(report.snapshot_path, self.store, datetime.now(timezone.utc))
        self.assertTrue(verdict.ok)
        raw = report.snapshot_path.read_bytes()
        report.snapshot_path.write_bytes(raw + b" ")
        tampered = accept(report.snapshot_path, self.store, datetime.now(timezone.utc))
        self.assertIn("digest_mismatch", tampered.blockers)
        report.snapshot_path.write_bytes(raw)
        prefix = json.loads(raw.decode())["identity"]
        digest, raw = encode_payload(records[0].payload)
        self.store.corrupt_payload(digest, b"mutated")
        broken = accept(report.snapshot_path, self.store, datetime.now(timezone.utc))
        self.assertIn("blob_mismatch", broken.blockers)
        self.store.corrupt_payload(digest, raw)
        restored = accept(report.snapshot_path, self.store, datetime.now(timezone.utc))
        self.assertTrue(restored.ok, restored.blockers)
        self.store.apply_page(
            [_listing("mkt-0002", "2026-12-06T10:00:00Z", "bbbb", cap="100000")],
            source="market", lane="listing", next_position="mkt-0002",
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        appended = accept(report.snapshot_path, self.store, datetime.now(timezone.utc))
        self.assertTrue(appended.ok, appended.blockers)
        self.assertIn("appended_since_seal", appended.warnings)
        self.assertEqual(prefix["count"], 1)

    def test_future_timestamp_blocks(self):
        records = [_listing("mkt-0001", "2026-12-06T09:00:00Z", "aaaa", cap="100000")]
        report = execute(self.store, group_sources(records, 10), self.settings, run_id="future", now=self.now)
        document = json.loads(report.snapshot_path.read_text(encoding="utf-8"))
        document["sealed_at"] = "2026-12-07T00:00:00Z"
        raw = __import__("meridian.util", fromlist=["dumps"]).dumps(document).encode()
        report.snapshot_path.write_bytes(raw)
        (Path(str(report.snapshot_path) + ".sha256")).write_text(sha256_bytes(raw) + "\n", encoding="utf-8")
        verdict = accept(report.snapshot_path, self.store, parse_time("2026-12-06T18:00:00Z"))
        self.assertIn("future_timestamp", verdict.blockers)

    def test_plan_ignores_listings_outside_the_window(self):
        rows = plan_reading_list(
            [{
                "asset_key": "ethereum:sample:aaaa",
                "symbol": "AAAA",
                "observed_at": "2026-10-01T09:00:00Z",
                "observation_id": 1,
                "market_cap": "1",
                "liquidity": "1",
            }],
            [],
            [],
            [],
            parse_time("2026-12-06T12:00:00Z"),
            lookback_days=21,
            min_types=3,
            list_limit=7,
        )
        self.assertEqual(rows, [])


class DemoTests(unittest.TestCase):
    def test_demo_is_repeatable_and_honest_about_labels(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        result = run_demo(Path(tmp.name))
        self.assertEqual(result["first"].status, "complete")
        self.assertEqual(result["first"].inserted, len(generate()))
        self.assertEqual(result["second"].inserted, 0)
        self.assertTrue(result["acceptance"].ok)
        self.assertTrue((Path(tmp.name) / "briefing.html").exists())
        html = (Path(tmp.name) / "briefing.html").read_text(encoding="utf-8")
        self.assertIn("Northwind", html)
        self.assertNotIn("<script>", html)
        roles = {row["asset_key"]: (row["role"], row["reason"]) for row in result["brief"]["enrolments"]}
        self.assertEqual(roles["ethereum:sample:nwrd"], ("listed", "packet_ready"))
        self.assertEqual(roles["ethereum:sample:both"], ("listed", "packet_ready"))
        self.assertEqual(roles["ethereum:sample:ppln"], ("thin_packet", "types_1"))
        self.assertEqual(roles["ethereum:sample:bolt"], ("thin_packet", "types_2"))
        by_label = result["brief"]["labels"]
        self.assertEqual(by_label["ethereum:sample:nwrd"]["week_pace"], "started:first_week")
        self.assertEqual(by_label["ethereum:sample:keel"]["week_pace"], "level:same_print_count")
        self.assertEqual(by_label["ethereum:sample:drop"]["week_pace"], "quieter:fewer_prints")
        self.assertEqual(by_label["ethereum:sample:both"]["week_pace"], "busier:more_prints")
        self.assertEqual(by_label["ethereum:sample:stale"]["week_pace"], "unknown:no_prints_either_week")
        self.assertNotIn("ethereum:sample:ppln", by_label)
        symbols = {row.symbol for row in result["brief"]["qualified"]}
        self.assertIn("NWRD", symbols)
        self.assertIn("BOTH", symbols)
        self.assertNotIn("STALE", symbols)
        wallets = {row["wallet"]: row for row in result["brief"]["wallets"]}
        self.assertTrue(wallets["sample:wallet:desk-2"]["concentrated"])
        self.assertFalse(wallets["sample:wallet:desk-1"]["concentrated"])
        store = Store(Path(tmp.name) / "meridian.sqlite")
        self.addCleanup(store.close)
        paper = next(row for row in store.latest() if row["symbol"] == "PPLN")
        self.assertEqual(paper["market_cap"], "90000")
        self.assertEqual(paper["high_cap"], "120000")
        heat = {row["asset_key"]: row for row in store.heat_rows()}
        self.assertIn("flow_unknown", heat["ethereum:sample:ppln"]["flags_json"])
        self.assertEqual(heat["ethereum:sample:stale"]["qualified"], 0)
        self.assertIn("no_recent_listing", heat["ethereum:sample:stale"]["reasons_json"])
        self.assertEqual(heat["ethereum:sample:nwrd"]["score"], "88.00")
        self.assertEqual(heat["ethereum:sample:both"]["score"], "100.00")
        self.assertEqual(heat["ethereum:sample:drop"]["qualified"], 1)
        self.assertGreater(store.unmatched_mentions(), -1)

    def test_html_escapes_text(self):
        brief = {
            "run_id": "t",
            "status": "complete",
            "data_clock": "2026-12-06T12:00:00Z",
            "started_at": "2026-12-06T12:00:00Z",
            "finished_at": "2026-12-06T12:00:00Z",
            "identity": {"count": 0, "root": "abc"},
            "snapshot_sha256": "def",
            "gaps": [{"source": "social", "code": "budget", "detail": "<script>alert(1)</script>"}],
            "stages": [],
            "inserted": 0,
            "qualified": [],
            "qualified_count": 0,
            "held_back": [],
            "enrolments": [],
            "labels": {},
            "wallets": [],
            "news": [],
            "cards": [],
            "unmatched_mentions": 0,
        }
        html = render_html(brief)
        self.assertIn("&lt;script&gt;", html)
        self.assertNotIn("<script>alert", html)


class FoldTests(unittest.TestCase):
    def test_latest_table_matches_an_independent_fold(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        store = Store(root / "db.sqlite")
        self.addCleanup(store.close)
        records = generate()
        listings = [record for record in records if record.kind == "listing"]
        # Insert newest first so the fold cannot depend on arrival order.
        store.apply_page(
            list(reversed(listings)), source="market", lane="listing",
            next_position=max(record.external_id for record in listings),
            day="2026-12-06", spent=0, at="2026-12-06T12:00:00Z",
        )
        def dec(value):
            return None if value is None else Decimal(value)

        folded = {}
        for row in store.listings():
            slot = folded.setdefault(row["asset_key"], {
                "high": None, "marker": None, "market_cap": None, "observation_id": None,
            })
            for piece in (dec(row["high_cap"]), dec(row["market_cap"])):
                if piece is not None and (slot["high"] is None or piece > slot["high"]):
                    slot["high"] = piece
            marker = (row["observed_at"], row["observation_id"])
            if slot["marker"] is None or marker > slot["marker"]:
                slot["marker"] = marker
                slot["market_cap"] = row["market_cap"]
                slot["observation_id"] = row["observation_id"]
        for row in store.latest():
            expect = folded[row["asset_key"]]
            self.assertEqual(row["market_cap"], expect["market_cap"])
            self.assertEqual(row["observation_id"], expect["observation_id"])
            got = None if row["high_cap"] is None else Decimal(row["high_cap"])
            self.assertEqual(got, expect["high"])


if __name__ == "__main__":
    unittest.main()
