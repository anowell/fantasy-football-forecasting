import unittest
from unittest.mock import patch

from import_espn import stat_line
from import_espn_league import cached_kicker_corrections, completed_teams, normalize, validate_defense_coverage


class LeagueScoringImport(unittest.TestCase):
    def payload(self, raw, total, kind=0, team=1):
        return {"players": [{"player": {"id": 1, "defaultPositionId": 1, "stats": [
            {"seasonId": 2026, "statSourceId": kind, "statSplitTypeId": 1,
             "scoringPeriodId": 3, "proTeamId": team, "stats": raw, "appliedTotal": total}]}}]}

    def normalize(self, payload, scoring, kind="actual", completed=None):
        return normalize(payload, {1: "qb"}, {"qb": {"position": "QB"}}, scoring, 2026, [3], kind, 100, completed)

    def test_completed_actual_preserves_usage_and_component_two_points(self):
        rows, _ = self.normalize(self.payload({"210": 1, "19": 1, "23": 6, "58": 2}, 2), {"two_point_conversions": 2})
        self.assertEqual(rows[0]["opportunity"], 8)
        self.assertEqual(rows[0]["stats"]["two_point_conversions"], 1)

    def test_lateral_yards_do_not_require_a_reception_in_actuals(self):
        stats, unavailable, _ = stat_line({"210": 1, "42": 80, "43": 1}, "WR", actual=True)
        self.assertNotIn("receptions", unavailable)
        self.assertEqual(stats["receiving_yards"], 80)

    def test_individual_defensive_touchdowns_and_sixty_yard_kicks_survive(self):
        stats, _, _ = stat_line({"93": .05, "103": .03, "104": .02}, "WR")
        self.assertAlmostEqual(stats["defensive_tds"], .1)
        stats, _, _ = stat_line({"210": 1, "74": 1, "201": 1}, "K", actual=True)
        self.assertEqual(stats["field_goals_60_plus"], 1)
        self.assertEqual(stats.get("field_goals_50_59", 0), 0)

    def test_missing_future_projection_is_not_zero(self):
        self.assertEqual(self.normalize(self.payload({}, 0, kind=1), {}, "projection")[0], [])
        self.assertEqual(self.normalize(self.payload({"210": 1}, 0, kind=1), {}, "projection")[0], [])
        self.assertEqual(len(self.normalize(self.payload({"210": 1}, 0), {})[0]), 1)

    def test_incomplete_game_actuals_are_not_imported_and_mismatch_rejected(self):
        self.assertEqual(self.normalize(self.payload({"210": 1, "3": 100}, 4), {"passing_yards": .04}, completed={3: set()})[0], [])
        with self.assertRaisesRegex(ValueError, "scoring mismatch"):
            self.normalize(self.payload({"210": 1, "3": 100}, 5), {"passing_yards": .04})

    def test_historical_kicker_correction_preserves_observation_date_and_marks_absent_bins(self):
        old = {"player_id": "k", "season": 2025, "week": 1, "kind": "actual", "source": "nflverse-weekly",
               "known_at": 10, "effective_at": 9, "stats": {"field_goals_50_plus": 2}}
        state = {"players": {"k": {"position": "K"}}, "evidence": [old]}
        raw = {"player_id": "k", "season": "2025", "week": "1", "season_type": "REG", "fg_made_50_59": "1"}
        with patch("import_espn_league.roster_source", return_value=([raw], {})):
            rows, _ = cached_kicker_corrections(state, None, 20)
        self.assertEqual((rows[0]["known_at"], rows[0]["effective_at"]), (20, 9))
        self.assertEqual(rows[0]["stats"]["field_goals_50_59"], 1)
        self.assertIn("field_goals_60_plus", rows[0]["unavailable_stats"])
        self.assertNotIn("field_goals_60_plus", rows[0]["stats"])
        self.assertEqual(old["stats"], {"field_goals_50_plus": 2})
        state["evidence"].extend(rows)
        with patch("import_espn_league.roster_source", return_value=([raw], {})):
            self.assertEqual(cached_kicker_corrections(state, None, 30)[0], [])

    def test_defense_coverage_uses_completed_schedule_not_all_32_teams(self):
        game = {"homeProTeamId": 1, "awayProTeamId": 2, "statsOfficial": True, "percentComplete": 100}
        schedule = {"settings": {"proTeams": [{"proGamesByScoringPeriod": {"3": [game], "4": [dict(game, statsOfficial=False)]}}]}}
        completed = completed_teams(schedule, [3, 4])
        self.assertEqual(completed, {3: {1, 2}, 4: set()})
        evidence = [{"kind": "actual", "week": 3, "player_id": p} for p in ["a", "b"]]
        self.assertEqual(validate_defense_coverage(evidence, {-16001: "a", -16002: "b"}, completed), {3: 2, 4: 0})
        with self.assertRaisesRegex(ValueError, "Incomplete completed-game"):
            validate_defense_coverage(evidence[:1], {-16001: "a", -16002: "b"}, completed)


if __name__ == "__main__":
    unittest.main()
