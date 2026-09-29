import unittest

from import_sleeper import ALLOWED, BONUSES, crosswalk, normalize, stat_line


def projection(stats, week=None, identity="4984", position="QB"):
    return {"player_id": identity, "season": "2026", "week": week,
            "season_type": "regular", "sport": "nfl", "category": "proj",
            "company": "rotowire", "stats": stats, "player": {"position": position},
            "date": "2026-12-31", "updated_at": 9999999999999}


class SleeperNormalization(unittest.TestCase):
    def test_real_season_totals_and_weekly_rows_keep_distinct_horizons(self):
        # Live Allen raw stats expose a difference from the provider's PPR score.
        season = {"fum_lost": 3., "gp": 18., "pass_2pt": 1., "pass_att": 474.,
                  "pass_cmp": 313., "pass_int": 10., "pass_td": 27., "pass_yd": 3650.,
                  "pts_ppr": 361.5, "rush_2pt": 1., "rush_att": 110., "rush_td": 11., "rush_yd": 535.}
        weekly = {"fum_lost": .18, "pass_2pt": .1, "pass_int": .72, "pass_td": 1.64,
                  "pass_yd": 235.21, "rush_2pt": .03, "rush_att": 5.82,
                  "rush_td": .55, "rush_yd": 26.3, "pts_ppr": 21.11}
        identities, pool = {"4984": "00-allen"}, {"00-allen": {"position": "QB"}}
        season_rows, _ = normalize([projection(season)], identities, pool, 2026, None, 42)
        week_rows, _ = normalize([projection(weekly, 1)], identities, pool, 2026, 1, 43)
        self.assertEqual(len(season_rows), 1)
        self.assertIsNone(season_rows[0]["week"])
        self.assertEqual(week_rows[0]["week"], 1)
        stats = season_rows[0]["stats"]
        score = (stats["passing_yards"] * .04 + stats["passing_tds"] * 4 - stats["interceptions"] * 2
                 + stats["rushing_yards"] * .1 + stats["rushing_tds"] * 6
                 + stats["two_point_conversions"] * 2 - stats["fumbles_lost"] * 2)
        self.assertAlmostEqual(score, 351.5)
        self.assertEqual(stats["passing_yards"], 3650.)
        self.assertIsNone(season_rows[0]["points"])
        self.assertIsNone(season_rows[0]["opportunity"])
        self.assertEqual((season_rows[0]["known_at"], season_rows[0]["effective_at"]), (42, 42))
        self.assertNotIn("pts_ppr", stats)

    def test_receiving_bonus_aliases_do_not_duplicate_ppr_or_invent_long_tds(self):
        raw = {"fum_lost": 1., "rec": 109., "rec_2pt": 1., "rec_td": 11.,
               "rec_yd": 1345., "rush_att": 3., "rush_yd": 16.,
               "rec_40p": 10.9, "bonus_rec_wr": 109., "pts_ppr": 311.1}
        stats, missing, estimated, _ = stat_line(raw, "WR", None)
        ppr = stats["receptions"] + stats["receiving_yards"] * .1 + stats["receiving_tds"] * 6
        ppr += stats["rushing_yards"] * .1 + stats["two_point_conversions"] * 2 - stats["fumbles_lost"] * 2
        self.assertAlmostEqual(ppr, 311.1)
        self.assertEqual(missing, BONUSES)
        self.assertNotIn("receiving_long_td_count", stats)
        self.assertIn("fumble_recovery_tds", estimated)
        _, _, estimated, _ = stat_line({"rec_yd": 30.}, "WR", 1)
        self.assertIn("receptions", estimated)

    def test_adp_only_idp_and_unknown_players_do_not_manufacture_forecasts(self):
        pool = {"p": {"position": "QB"}}
        records, unknown = normalize([projection({"gp": 18., "adp_ppr": 24.}),
                                      projection({"pass_yd": 123.}, identity="new"),
                                      projection({"sack": 1.}, identity="idp", position="LB")],
                                     {"4984": "p"}, pool, 2026, None, 1)
        self.assertEqual(records, [])
        self.assertEqual(unknown, ["new"])

    def test_kicker_missing_season_bins_and_weekly_residuals_are_explicit(self):
        season, _, estimated, _ = stat_line({"fgm_40_49": 8., "fgm_50p": 5.,
                                             "fgm_yds": 642., "fgmiss_40_49": 1., "fgmiss_50p": 2.,
                                             "xpm": 34., "xpmiss": 2.}, "K", None)
        self.assertEqual(estimated, ["field_goals_0_39", "missed_field_goals", "one_point_safeties", "two_point_returns"])
        self.assertNotIn("field_goals_0_39", season)
        weekly, _, estimated, _ = stat_line({"fga": 1.99, "fgm": 1.64, "fgm_0_19": .05,
                                             "fgm_20_29": .25, "fgm_30_39": .45, "fgm_40_49": .4,
                                             "xpm": 2.4, "xpmiss": .12}, "K", 1)
        self.assertAlmostEqual(weekly["field_goals_0_39"], .75)
        self.assertAlmostEqual(weekly["field_goals_50_plus"], .49)
        self.assertAlmostEqual(weekly["missed_field_goals"], .35)
        self.assertEqual(estimated, ["one_point_safeties", "two_point_returns"])
        with self.assertRaisesRegex(ValueError, "exceed"):
            stat_line({"fgm": 1., "fgm_40_49": 2.}, "K", 1)
        with self.assertRaisesRegex(ValueError, "exceed"):
            stat_line({"fgm": 1., "fga": .5}, "K", 1)

    def test_newly_published_season_categories_are_not_estimated_nonzero(self):
        stats, _, estimated, _ = stat_line({"fgm": 30., "fgm_40_49": 8., "fgm_50p": 5., "fgmiss": 3.}, "K", None)
        self.assertEqual(stats["field_goals_0_39"], 17.)
        self.assertEqual(stats["missed_field_goals"], 3.)
        self.assertEqual(estimated, ["one_point_safeties", "two_point_returns"])
        stats, _, estimated, _ = stat_line({"sack": 40., "safe": 1., "def_td": 2., "st_td": 1.}, "DST", None)
        self.assertEqual(stats["defensive_safeties"], 1.)
        self.assertEqual(stats["defensive_tds"], 2.)
        self.assertEqual(stats["return_tds"], 1.)
        self.assertFalse(set(stats) & set(estimated))

    def test_dst_never_imports_phantom_shutout_or_mean_based_probability(self):
        season, _, estimated, _ = stat_line({"sack": 40., "int": 12., "fum_rec": 9.,
                                            "blk_kick": 1., "gp": 1., "pts_allow_0": 1.,
                                            "pts_ppr": 84.}, "DST", None)
        self.assertTrue(set(ALLOWED) <= set(estimated))
        self.assertFalse(set(ALLOWED) & set(season))
        self.assertIn("defensive_tds", estimated)
        weekly, _, estimated, _ = stat_line({"sack": 2.42, "def_td": .19, "st_td": .05,
                                            "pass_int_td": .09, "def_fum_td": .09,
                                            "def_kr_td": .05, "def_pr_td": .05,
                                            "pts_allow": 22.25, "pts_allow_21_27": 1.}, "DST", 1)
        self.assertEqual(weekly["defensive_tds"], .19)
        self.assertEqual(weekly["return_tds"], .05)
        self.assertFalse(set(ALLOWED) & set(weekly))
        self.assertEqual(set(estimated), set(ALLOWED) | {"one_point_safeties", "two_point_returns"})

    def test_wrong_horizons_companies_duplicate_and_bad_numbers_fail(self):
        pool = {"p": {"position": "QB"}}
        row = projection({"pass_yd": 200.}, 1)
        for altered in [dict(row, week=None), dict(row, season="2025"),
                        dict(row, company="other"), dict(row, category="stat")]:
            with self.assertRaises(ValueError):
                normalize([altered], {"4984": "p"}, pool, 2026, 1, 1)
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            normalize([row, row], {"4984": "p"}, pool, 2026, 1, 1)
        for bad in [True, "12", float("nan"), float("inf")]:
            with self.assertRaisesRegex(ValueError, "Invalid numeric"):
                stat_line({"pass_yd": bad}, "QB", 1)

    def test_latest_canonical_ids_and_dst_aliases_preserve_metadata(self):
        rows = [{"week": "1", "sleeper_id": "10", "gsis_id": "old"},
                {"week": "2", "sleeper_id": "20", "gsis_id": "current"},
                {"week": "2", "sleeper_id": "30", "gsis_id": "outside"}]
        pool = {"old": {"position": "RB"}, "current": {"position": "RB"},
                "nfl-dst-la": {"position": "DST", "nfl_team": "LA"},
                "nfl-dst-was": {"position": "DST", "nfl_team": "WAS"}}
        identities = crosswalk(rows, pool)
        self.assertEqual(identities, {"20": "current", "LAR": "nfl-dst-la", "WAS": "nfl-dst-was"})
        records, _ = normalize([projection({"sack": 2.}, 1, "LAR", "DEF")], identities, pool, 2026, 1, 1)
        self.assertEqual(records[0]["player_id"], "nfl-dst-la")
        rows.append({"week": "2", "sleeper_id": "20", "gsis_id": "old"})
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            crosswalk(rows, pool)


if __name__ == "__main__":
    unittest.main()
