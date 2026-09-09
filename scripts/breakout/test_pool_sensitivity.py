import unittest

import pandas as pd
from career import evaluate
from pool_sensitivity import pool_mask


class BreakoutTemporalIsolationTests(unittest.TestCase):
    def test_future_labels_and_outliers_do_not_change_fitted_models(self):
        rows = []
        for position in ["QB", "RB", "WR", "TE"]:
            for year in range(2016, 2026):
                for player in range(4):
                    rows.append(
                        {
                            "position": position,
                            "target_season": year,
                            "player_id": f"{position}{player}",
                            "name": f"{position}{player}",
                            "lag_primary_elite": False,
                            "lag_shallow_elite": False,
                            "lag_points": float(player * 10 + year % 3)
                            if player
                            else float("nan"),
                            "target_breakout": (player + year) % 3 == 0,
                        }
                    )
        original = pd.DataFrame(rows)
        altered = original.copy()
        future = altered.target_season >= 2023
        altered.loc[future, "target_breakout"] = ~altered.loc[future, "target_breakout"]
        altered.loc[future, "lag_points"] = 1e9
        before_metrics, _, before_coefficients = evaluate(
            original, "target_breakout", "test", {"production": ["lag_points"]}
        )
        after_metrics, _, after_coefficients = evaluate(
            altered, "target_breakout", "test", {"production": ["lag_points"]}
        )
        self.assertEqual(before_coefficients, after_coefficients)
        self.assertEqual(
            [x for x in before_metrics if x["split"] == "validation"],
            [x for x in after_metrics if x["split"] == "validation"],
        )

    def test_pool_keeps_early_draft_reserves_without_using_outcomes(self):
        frame = pd.DataFrame(
            {
                "position": ["QB", "WR", "TE", "RB"],
                "lag_rank": [24, 100, 50, 61],
                "lag_career_season": [8, 2, 4, 3],
                "lag_draft_round": [6, 3, 1, 4],
            }
        )
        self.assertEqual(pool_mask(frame).tolist(), [True, True, False, False])


if __name__ == "__main__":
    unittest.main()
