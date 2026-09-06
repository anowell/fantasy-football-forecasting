import unittest
from import_nflverse import stat_line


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


if __name__ == "__main__":
    unittest.main()
