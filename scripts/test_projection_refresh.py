import json
from pathlib import Path
import tempfile
import unittest

from projection_refresh import withdrawals


class ProjectionRefresh(unittest.TestCase):
    def test_omissions_withdraw_only_prior_projections_in_completed_scope(self):
        base = {"player_id": "missing", "season": 2026, "week": 4,
                "kind": "projection", "source": "feed", "known_at": 10,
                "effective_at": 10, "points": 15, "stats": None}
        rows = [base, dict(base, player_id="present"), dict(base, week=None),
                dict(base, week=3), dict(base, source="other"),
                dict(base, season=2025), dict(base, kind="actual"),
                dict(base, player_id="outside"),
                dict(base, player_id="withdrawn", known_at=15, withdrawn=True),
                dict(base, player_id="future", known_at=30)]
        scope = {"weeks": [4], "player_ids": {"missing", "present", "withdrawn", "future"}, "known_at": 20}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "previous.json"
            path.write_text(json.dumps({"state": {"evidence": rows}}))
            result = withdrawals(path, [dict(base, player_id="present")], "feed", 2026, [scope])
            self.assertEqual([(r["player_id"], r["week"]) for r in result], [("missing", 4)])
            self.assertTrue(result[0]["withdrawn"])
            self.assertIsNone(result[0]["points"])
            self.assertIsNone(result[0]["stats"])
            self.assertEqual(result[0]["known_at"], 20)
            path.write_text(json.dumps({"evidence": rows + result}))
            self.assertEqual(withdrawals(path, [], "feed", 2026, [dict(scope, player_ids={"missing"})]), [])

    def test_equal_timestamp_omission_is_rejected(self):
        row = {"player_id": "x", "season": 2026, "week": None, "kind": "projection",
               "source": "feed", "known_at": 20, "effective_at": 20}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "previous.json"
            path.write_text(json.dumps({"evidence": [row]}))
            with self.assertRaisesRegex(ValueError, "same source timestamp"):
                withdrawals(path, [], "feed", 2026,
                            [{"weeks": [None], "player_ids": {"x"}, "known_at": 20}])


if __name__ == "__main__":
    unittest.main()
