import contextlib
import csv
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from import_nflverse import main, stat_line


class StatNormalization(unittest.TestCase):
    def test_inclusive_thresholds_and_stacked_counts(self):
        below = stat_line({"passing_yards": "299", "rushing_yards": "99", "receiving_yards": "99"})
        boundary = stat_line({"passing_yards": "400", "rushing_yards": "200", "receiving_yards": "100"})
        self.assertEqual(below["passing_300_bonus_count"], 0)
        self.assertEqual(below["rushing_100_bonus_count"], 0)
        self.assertEqual(boundary["passing_300_bonus_count"], 1)
        self.assertEqual(boundary["passing_400_bonus_count"], 1)
        self.assertEqual(boundary["rushing_100_bonus_count"], 1)
        self.assertEqual(boundary["rushing_200_bonus_count"], 1)
        self.assertEqual(boundary["receiving_100_bonus_count"], 1)

    def test_unusual_scoring_categories_survive_normalization(self):
        result = stat_line({"passing_2pt_conversions": "1", "receiving_2pt_conversions": "1", "rushing_2pt_conversions": "1",
                            "fumbles_lost_total": "2", "fumble_recovery_tds": "1", "special_teams_tds": "1"})
        self.assertEqual(result["two_point_conversions"], 3)
        self.assertEqual(result["fumbles_lost"], 2)
        self.assertEqual(result["fumble_recovery_tds"], 1)
        self.assertEqual(result["return_tds"], 1)

    def test_blocked_kicks_are_distinct_from_misses_in_source(self):
        result = stat_line({"fg_made_50_59": "1", "fg_made_60_": "1", "fg_missed": "1", "fg_blocked": "1", "pat_blocked": "1"})
        self.assertEqual(result["field_goals_50_plus"], 2)
        self.assertEqual(result["missed_field_goals"], 2)
        self.assertEqual(result["missed_extra_points"], 1)

    def test_nonfinite_source_values_fail(self):
        with self.assertRaises(ValueError):
            stat_line({"passing_yards": "NaN"})


class RosterNormalization(unittest.TestCase):
    def test_defenses_use_latest_team_rows_once_without_inventing_scores(self):
        buffer = io.StringIO()
        columns = ["gsis_id", "week", "full_name", "jersey_number", "position", "team", "status"]
        writer = csv.DictWriter(buffer, fieldnames=columns)
        writer.writeheader()
        for identity, week, position, team in [("old", 1, "RB", "NYJ"),
                                                ("rb", 2, "RB", "BUF"),
                                                ("wr", 2, "WR", "BUF"),
                                                ("dt", 2, "DT", "SEA")]:
            writer.writerow(dict(zip(columns, [identity, week, identity, 1, position, team, "ACT"])))
        content = buffer.getvalue().encode()
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            (cache / "rosters.csv").write_bytes(content)
            (cache / "rosters-2026.json").write_text(json.dumps({
                "file": "rosters.csv", "sha256": hashlib.sha256(content).hexdigest(), "retrieved_at": 42}))
            output = cache / "normalized.json"
            args = ["import_nflverse.py", "--roster-year", "2026", "--offline",
                    "--cache", str(cache), "--output", str(output)]
            with patch("sys.argv", args), contextlib.redirect_stdout(io.StringIO()):
                main()
            result = json.loads(output.read_text())
            players = {player["id"]: player for player in result["players"]}
            self.assertEqual(set(players), {"rb", "wr", "nfl-dst-buf", "nfl-dst-sea"})
            self.assertEqual(result["evidence"], [])
            self.assertEqual(players["nfl-dst-buf"], {
                "id": "nfl-dst-buf", "name": "BUF Defense / Special Teams", "nfl_team": "BUF",
                "position": "DST", "number": None, "bye_week": None, "status": "active"})
            self.assertEqual(players["nfl-dst-sea"]["position"], "DST")
            manifest = json.loads(output.with_suffix(".manifest.json").read_text())
            self.assertEqual(manifest["team_defenses"], 2)
            self.assertEqual(manifest["importer"], "nflverse-weekly-v2")


if __name__ == "__main__":
    unittest.main()
