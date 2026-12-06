"""Reading-list boundaries and the rule that a missing measurement is not a zero."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import unittest

from meridian.derive.heat import score_packet
from meridian.derive.labels import label_pace
from meridian.derive.screen import plan_reading_list

AS_OF = datetime(2026, 12, 6, 11, 50, tzinfo=timezone.utc)


def _row(**overrides):
    row = {
        "asset_key": "ethereum:sample:x",
        "symbol": "X",
        "name": "X",
        "observation_id": 1,
        "observed_at": "2026-12-06T11:00:00Z",
        "market_cap": "100000",
        "liquidity": "1000",
        "volume_1h": "8000",
        "holders": "10",
        "high_cap": "100000",
        "price": "1.10",
        "created_at": "2026-11-01T00:00:00Z",
        "pool_state": "measured",
        "safety_json": '{"disclosed":"yes"}',
    }
    row.update(overrides)
    return row


def _print(when, observation_id=1):
    return {"observed_at": when, "observation_id": observation_id}


def _score(row, listings, note, buys, sells):
    return score_packet(
        row,
        as_of=AS_OF,
        window_listings=listings,
        note_matched=note,
        buy_count=buys,
        sell_count=sells,
        fresh_hours=36,
        points_fresh=45,
        points_listed=20,
        points_note=35,
        points_two_sided=20,
        points_one_sided=8,
    )


class HeatTests(unittest.TestCase):
    def test_missing_measurements_do_not_become_zero(self):
        scored = _score(_row(), [], None, None, None)
        self.assertIsNone(scored.score)
        self.assertIsNone(scored.components["listing_points"])
        self.assertIsNone(scored.components["note_points"])
        self.assertIsNone(scored.components["flow_points"])
        self.assertFalse(scored.qualified)
        self.assertIn("no_measured_components", scored.reasons)
        self.assertIn("note_unknown", scored.flags)
        self.assertIn("flow_unknown", scored.flags)

    def test_score_is_the_sum_of_measured_points(self):
        scored = _score(
            _row(),
            [_print("2026-12-06T10:00:00Z")],
            False,
            1,
            0,
        )
        self.assertEqual(scored.components["listing_points"], 45)
        self.assertEqual(scored.components["note_points"], 0)
        self.assertEqual(scored.components["flow_points"], 8)
        self.assertEqual(scored.score, Decimal("53.00"))
        self.assertTrue(scored.qualified)
        self.assertNotIn("flow_unknown", scored.flags)

    def test_an_older_listing_is_worth_fewer_points(self):
        older = _score(_row(), [_print("2026-12-04T12:00:00Z")], True, 1, 1)
        self.assertEqual(older.components["listing_points"], 20)
        self.assertEqual(older.components["note_points"], 35)
        self.assertEqual(older.components["flow_points"], 20)
        self.assertEqual(older.score, Decimal("75.00"))
        fresh = _score(_row(), [_print("2026-12-05T12:00:00Z")], True, 1, 1)
        self.assertEqual(fresh.components["listing_points"], 45)

    def test_no_wallet_rows_stay_unknown(self):
        scored = _score(_row(), [_print("2026-12-06T10:00:00Z")], False, 0, 0)
        self.assertIsNone(scored.components["flow_points"])
        self.assertIn("flow_unknown", scored.flags)
        self.assertTrue(scored.qualified)
        self.assertEqual(scored.score, Decimal("45.00"))

    def test_a_listing_outside_the_heat_window_is_not_qualified(self):
        scored = _score(_row(observed_at="2026-11-18T12:00:00Z"), [], False, None, None)
        self.assertEqual(scored.components["note_points"], 0)
        self.assertIsNone(scored.components["listing_points"])
        self.assertFalse(scored.qualified)
        self.assertIn("no_recent_listing", scored.reasons)
        self.assertNotIn("no_measured_components", scored.reasons)


class LabelTests(unittest.TestCase):
    def test_week_counts(self):
        self.assertEqual(label_pace(2, 1), ("busier", "more_prints"))
        self.assertEqual(label_pace(1, 2), ("quieter", "fewer_prints"))
        self.assertEqual(label_pace(1, 0), ("started", "first_week"))
        self.assertEqual(label_pace(2, 2), ("level", "same_print_count"))
        self.assertEqual(label_pace(0, 0), ("unknown", "no_prints_either_week"))


class ScreenTests(unittest.TestCase):
    def _row(self, asset, when, kind, observation_id=1, symbol="X"):
        if kind == "news":
            return {"project_key": symbol, "observed_at": when, "observation_id": observation_id}
        return {
            "asset_key": asset,
            "symbol": symbol,
            "observed_at": when,
            "observation_id": observation_id,
            "market_cap": "1",
            "liquidity": "1",
        }

    def test_packets_rank_by_evidence_types(self):
        full = "ethereum:sample:full"
        three = "ethereum:sample:three"
        thin = "ethereum:sample:thin"
        listings = [
            self._row(full, "2026-12-06T09:00:00Z", "listing", 1, "FULL"),
            self._row(three, "2026-12-06T10:00:00Z", "listing", 2, "THREE"),
            self._row(thin, "2026-12-06T11:00:00Z", "listing", 3, "THIN"),
        ]
        mentions = [
            self._row(full, "2026-12-06T09:05:00Z", "mention", 4),
            self._row(three, "2026-12-06T10:05:00Z", "mention", 5),
        ]
        wallets = [
            self._row(full, "2026-12-06T09:10:00Z", "wallet", 6),
            self._row(three, "2026-12-06T10:10:00Z", "wallet", 7),
        ]
        news = [self._row(full, "2026-12-06T09:20:00Z", "news", 8, "full")]
        planned = {
            row["asset_key"]: (row["role"], row["reason"])
            for row in plan_reading_list(
                listings, mentions, wallets, news, AS_OF,
                lookback_days=21, min_types=3, list_limit=1,
            )
        }
        self.assertEqual(planned[full], ("listed", "packet_ready"))
        self.assertEqual(planned[three], ("list_overflow", "reading_list_full"))
        self.assertEqual(planned[thin], ("thin_packet", "types_1"))

    def test_evidence_outside_the_window_does_not_count(self):
        asset = "ethereum:sample:old"
        planned = plan_reading_list(
            [self._row(asset, "2026-11-01T12:00:00Z", "listing", 1, "OLD")],
            [self._row(asset, "2026-11-01T12:00:00Z", "mention", 2)],
            [self._row(asset, "2026-11-01T12:00:00Z", "wallet", 3)],
            [],
            AS_OF,
            lookback_days=21,
            min_types=3,
            list_limit=7,
        )
        self.assertEqual(planned, [])


if __name__ == "__main__":
    unittest.main()
