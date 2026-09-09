"""Integrity tests for temporal cohorts, participation, and reproducible snapshots."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
from dataset import SUMS, augment_participation, build_cohorts, season_table, source


def season(player, year, rank=30, points=100, games=10, position="WR"):
    return {
        "player_id": player,
        "name": player,
        "position": position,
        "season": year,
        "rank": rank,
        "points": points,
        "games": games,
        "ppg": points / games,
        "birth_date": "1990-01-01",
        "rookie_season": 2014,
        "team": "AAA",
    }


class CohortTests(unittest.TestCase):
    def test_non_survivors_retained_and_rookies_excluded(self):
        seasons = pd.DataFrame(
            [
                season("retired", 2015),
                season("elite", 2015, 1),
                season("elite", 2016, 2),
                season("rookie", 2016, 4),
                season("too_few_games", 2015, games=3),
            ]
        )
        cohort = build_cohorts(seasons, 2016, 2016).set_index("player_id")
        self.assertEqual(set(cohort.index), {"retired", "elite"})
        self.assertEqual(cohort.loc["retired", "target_points"], 0)
        self.assertFalse(cohort.loc["retired", "target_observed"])
        self.assertFalse(cohort.loc["retired", "target_breakout"])
        self.assertTrue(cohort.loc["elite", "lag_primary_elite"])
        self.assertTrue(cohort.loc["elite", "target_elite_retention"])
        self.assertFalse(cohort.loc["elite", "target_breakout"])

    def test_future_outcomes_do_not_change_features(self):
        past = season("breakout", 2015)
        future = season("breakout", 2016, 3, 250)
        first = build_cohorts(pd.DataFrame([past, future]), 2016, 2016)
        future.update(points=0, games=1, rank=200, ppg=0, team="BBB")
        second = build_cohorts(pd.DataFrame([past, future]), 2016, 2016)
        lag = [c for c in first if c.startswith("lag_")]
        pd.testing.assert_frame_equal(first[lag], second[lag])
        self.assertTrue(first.target_breakout.item())
        self.assertTrue(first.target_ppg_gain.item())
        self.assertFalse(second.target_breakout.item())

    def test_ppg_gain_requires_both_thresholds_and_eight_games(self):
        rows = []
        for name, ppg, games in [
            ("relative_only", 12, 10),
            ("absolute_only", 13, 7),
            ("both", 13, 10),
        ]:
            rows += [
                season(name, 2015),
                season(name, 2016, points=ppg * games, games=games),
            ]
        c = build_cohorts(pd.DataFrame(rows), 2016, 2016).set_index("player_id")
        self.assertEqual(
            c.target_ppg_gain.to_dict(),
            {"absolute_only": False, "both": True, "relative_only": False},
        )

    def test_position_transition_is_retained_but_not_false_positional_success(self):
        c = build_cohorts(
            pd.DataFrame(
                [
                    season("hybrid", 2015, position="QB"),
                    season("hybrid", 2016, rank=9, points=200, position="TE"),
                ]
            ),
            2016,
            2016,
        )
        self.assertEqual(len(c), 1)
        self.assertFalse(c.target_breakout.item())
        self.assertTrue(c.target_position_changed.item())
        self.assertTrue(c.target_transition_elite.item())
        self.assertTrue(c.target_ppg_gain.item())

    def test_2026_features_have_no_outcome_columns(self):
        c = build_cohorts(
            pd.DataFrame([season("player", 2025)]), 2026, 2026, outcomes=False
        )
        self.assertEqual([x for x in c if x.startswith("target_")], ["target_season"])
        self.assertEqual(c.lag_career_season.item(), 13)


class ParticipationTests(unittest.TestCase):
    def test_first_ever_eligibility_uses_same_position_career_peak(self):
        weekly = []
        for year, position, competitors in [
            (2015, "QB", 13),
            (2016, "TE", 0),
            (2017, "QB", 12),
            (2018, "QB", 0),
        ]:
            for identity in ["hybrid"] + [f"peer{i}" for i in range(competitors)]:
                for week in range(1, 5):
                    weekly.append(
                        {
                            **dict.fromkeys(SUMS, 0.0),
                            "player_id": identity,
                            "player_display_name": identity,
                            "season": year,
                            "week": week,
                            "position": position,
                            "team": "AAA",
                            "offense_snaps": 10.0,
                            "snap_only_appearance": False,
                            "fantasy_points_ppr": 1.0 if identity == "hybrid" else 2.0,
                        }
                    )
        players = pd.DataFrame(
            {
                "gsis_id": ["hybrid"] + [f"peer{i}" for i in range(13)],
                "birth_date": "1990-01-01",
                "rookie_season": 2015,
                "draft_year": 2015,
                "draft_round": 1,
                "draft_pick": 10,
            }
        )
        seasons = season_table(pd.DataFrame(weekly), players)
        hybrid = seasons[seasons.player_id == "hybrid"].set_index("season")
        self.assertEqual(
            hybrid.prior_peak_rank.to_dict(), {2015: 14, 2016: 1, 2017: 13, 2018: 1}
        )
        cohort = build_cohorts(seasons, 2018, 2018).set_index("player_id")
        self.assertGreater(cohort.loc["hybrid", "lag_prior_peak_rank"], 12)
        self.assertTrue(cohort.loc["hybrid", "target_breakout"])

    def test_zero_stat_game_added_and_historical_position_corrected(self):
        weekly = pd.DataFrame(
            [
                dict(
                    player_id="id",
                    player_display_name="Name Player",
                    season=2015,
                    week=1,
                    position="TE",
                    team="AAA",
                    season_type="REG",
                    game_id="one",
                    **dict.fromkeys(SUMS, 0.0),
                )
            ]
        )
        snaps = pd.DataFrame(
            [
                {
                    "pfr_player_id": "pfr",
                    "player": "Name Player",
                    "season": 2015,
                    "week": w,
                    "position": "WR",
                    "team": "AAA",
                    "game_type": "REG",
                    "game_id": str(w),
                    "offense_snaps": 10.0,
                    "defense_snaps": 0.0,
                    "st_snaps": 0.0,
                    "offense_pct": 0.2,
                }
                for w in [1, 2]
            ]
        )
        players = pd.DataFrame([{"gsis_id": "id", "pfr_id": "pfr"}])
        result, audit = augment_participation(weekly, snaps, players)
        self.assertEqual(len(result), 2)
        self.assertEqual(set(result.position), {"WR"})
        self.assertEqual(audit["historical_position_corrections"], 1)
        self.assertEqual(audit["added_zero_stat_player_weeks"], 1)
        self.assertEqual(result.fantasy_points_ppr.sum(), 0)

    def test_trends_are_nonoverlapping_and_short_seasons_missing(self):
        weekly = []
        players = []
        for identity, games in [("full", 12), ("short", 11)]:
            players.append(
                {
                    "gsis_id": identity,
                    "birth_date": "1990-01-01",
                    "rookie_season": 2015,
                    "draft_year": 2015,
                    "draft_round": 1,
                    "draft_pick": 10,
                }
            )
            for week in range(1, games + 1):
                row = dict(
                    player_id=identity,
                    season=2015,
                    week=week,
                    team="AAA",
                    position="WR",
                    player_display_name=identity,
                    offense_snaps=10.0,
                    snap_only_appearance=False,
                    **dict.fromkeys(SUMS, 0.0),
                )
                row["fantasy_points_ppr"] = float(week)
                weekly.append(row)
        seasons = season_table(pd.DataFrame(weekly), pd.DataFrame(players)).set_index(
            "player_id"
        )
        self.assertEqual(seasons.loc["full", "trend_ppg"], 6)
        self.assertTrue(np.isnan(seasons.loc["short", "trend_ppg"]))
        self.assertEqual(seasons.loc["full", "games"], 12)


class CacheTests(unittest.TestCase):
    def test_offline_hash_mismatch_fails_before_read(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            (cache / "data.parquet").write_bytes(b"modified")
            (cache / "test.json").write_text(
                json.dumps(
                    {
                        "file": "data.parquet",
                        "sha256": hashlib.sha256(b"original").hexdigest(),
                    }
                )
            )
            with self.assertRaisesRegex(ValueError, "Hash mismatch"):
                source(cache, "test", "test", offline=True)


if __name__ == "__main__":
    unittest.main()
