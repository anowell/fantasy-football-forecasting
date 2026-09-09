import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from import_fftoday import cached_page, identities, numeric, parse_page, projection_evidence, resolve, stat_line


def table(heading="Quarterback Projections: 2026 Regular Season, Updated: 9/6/2026", value="3,787"):
    keys = ["FName", "TeamAbb", "ByeWeek", "PaYd", "PaTD", "PaINT", "RuYd", "RuTD", "FFPts"]
    values = ['<a href="/stats/players/16228/Josh_Allen">Josh Allen</a>', "BUF", "7", value, "26", "9", "567", "12", "384.2"]
    return (f'<table><tr><td>{heading}</td></tr><tr><td>FFToday Half-PPR Scoring<table>'
            '<tr class="tableclmhdr">' + ''.join(f'<td><a href="?order_by={key}&amp;sort_order=ASC">{key}</a></td>' for key in keys) + '</tr><tr>'
            + ''.join(f'<td>{value}</td>' for value in values) + '</tr></table></td></tr></table>'
            '<a href="?Season=2026&amp;PosID=10&amp;LeagueID=193033&amp;cur_page=1">Next Page</a>')


class FFTodayParsing(unittest.TestCase):
    def test_season_totals_retain_null_week_and_retrieval_time(self):
        rows, metadata = parse_page(table(), 2026, "QB", False)
        entry = projection_evidence("gsis", rows[0], "QB", 2026, metadata["week"], 100)
        self.assertIsNone(entry["week"])
        self.assertEqual((entry["known_at"], entry["effective_at"]), (100, 100))
        self.assertEqual(entry["stats"]["passing_yards"], 3787)
        self.assertEqual(entry["stats"]["interceptions"], 9)
        self.assertIsNone(entry["points"])
        self.assertIn("fumbles_lost", entry["estimated_stats"])
        self.assertNotIn("fumbles_lost", entry["stats"])
        self.assertIn("passing_300_bonus_count", entry["unavailable_stats"])
        self.assertIn("cur_page=1", metadata["next_page"])

    def test_weekly_metadata_is_explicit_and_wrong_horizons_fail(self):
        html = table("Quarterback Projections 2026 Week 1", "252.0")
        rows, metadata = parse_page(html, 2026, "QB", True)
        entry = projection_evidence("gsis", rows[0], "QB", 2026, metadata["week"], 100)
        self.assertEqual(entry["week"], 1)
        self.assertEqual(entry["stats"]["passing_yards"], 252)
        for content, season, weekly in [(html, 2025, True), (html, 2026, False), (table(), 2026, True)]:
            with self.assertRaisesRegex(ValueError, "heading"):
                parse_page(content, season, "QB", weekly)

    def test_blank_stats_stay_missing_and_nonfinite_values_fail(self):
        rows, _ = parse_page(table(value="—"), 2026, "QB", False)
        stats, missing = stat_line(rows[0], "QB")
        self.assertNotIn("passing_yards", stats)
        self.assertIn("passing_yards", missing)
        for value in ["NaN", "inf", "bad"]:
            with self.assertRaises(ValueError):
                numeric(value)

    def test_kicking_and_defense_do_not_invent_distance_or_allowed_points(self):
        kicker = projection_evidence("k", {"fgm": "30", "fga": "33", "epm": "40", "epa": "41"}, "K", 2026, None, 100)
        self.assertEqual(kicker["stats"]["missed_field_goals"], 3)
        self.assertEqual(kicker["stats"]["missed_extra_points"], 1)
        self.assertIn("field_goals_50_plus", kicker["estimated_stats"])
        self.assertNotIn("field_goals_0_39", kicker["stats"])
        defense = projection_evidence("dst", {"sack": "40", "pa": "325"}, "DST", 2026, None, 100)
        self.assertEqual(defense["stats"]["defensive_sacks"], 40)
        self.assertIn("points_allowed_0", defense["estimated_stats"])
        self.assertNotIn("points_allowed_35_plus", defense["stats"])
        with self.assertRaises(ValueError):
            stat_line({"fgm": "4", "fga": "3"}, "K")

    def test_exact_name_team_position_crosswalk_and_ambiguity(self):
        pool = {"walker": {"name": "Kenneth Walker III", "position": "RB", "nfl_team": "JAX"},
                "dst": {"name": "JAX Defense / Special Teams", "position": "DST", "nfl_team": "JAX"}}
        index = identities(pool)
        self.assertEqual(resolve({"fname": "Kenneth Walker", "teamabb": "JAC"}, "RB", index), "walker")
        self.assertIsNone(resolve({"fname": "Kenneth Walker", "teamabb": "SEA"}, "RB", index))
        self.assertEqual(resolve({"city": "Jacksonville Jaguars"}, "DST", index), "dst")
        aliases = [{"gsis_id": "walker", "week": "1", "team": "JAX", "first_name": "Ken", "last_name": "Walker", "football_name": "Kenneth"}]
        self.assertEqual(resolve({"fname": "Ken Walker", "teamabb": "JAC"}, "RB", identities(pool, aliases)), "walker")
        pool["duplicate"] = dict(pool["walker"])
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            resolve({"fname": "Kenneth Walker", "teamabb": "JAC"}, "RB", identities(pool))

    def test_scoring_profile_and_layout_changes_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "heading"):
            parse_page(table(), 2026, "RB", False)
        with self.assertRaisesRegex(ValueError, "scoring profile"):
            parse_page(table().replace("FFToday Half-PPR", "Custom"), 2026, "QB", False)
        with self.assertRaisesRegex(ValueError, "column count"):
            parse_page(table().replace('<td>384.2</td>', ''), 2026, "QB", False)


class FFTodayCache(unittest.TestCase):
    def test_offline_snapshot_checks_url_and_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            raw = table().encode()
            (cache / "raw.html").write_bytes(raw)
            (cache / "page.manifest.json").write_text(json.dumps({"source_url": "url", "retrieved_at": 100, "file": "raw.html", "sha256": hashlib.sha256(raw).hexdigest()}))
            self.assertEqual(cached_page(cache, "page", "url", True)[0], table())
            with self.assertRaisesRegex(ValueError, "URL differs"):
                cached_page(cache, "page", "other-url", True)
            (cache / "raw.html").write_bytes(b"tampered")
            with self.assertRaisesRegex(ValueError, "Hash mismatch"):
                cached_page(cache, "page", "url", True)


if __name__ == "__main__":
    unittest.main()
