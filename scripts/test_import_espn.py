import json
from pathlib import Path
import tempfile
import unittest

from import_espn import cached_json, crosswalk, normalize, normalize_rankings, stat_line


class ProjectionNormalization(unittest.TestCase):
    def test_only_requested_weekly_forecasts_survive(self):
        def row(season, source, split, week, stats):
            return {"seasonId": season, "statSourceId": source, "statSplitTypeId": split,
                    "scoringPeriodId": week, "stats": stats}
        player = {"id": 7, "defaultPositionId": 1, "stats": [
            row(2026, 1, 0, 0, {"3": 4000}), row(2025, 1, 1, 1, {"3": 300}),
            row(2026, 0, 1, 1, {"3": 400}), row(2026, 1, 1, 1, {"3": 223.5}),
            row(2026, 1, 1, 2, {"3": 240}), row(2026, 1, 1, 3, {})]}
        records, absent = normalize([player], {7: "gsis"}, {"gsis": {"position": "QB"}}, 2026, [1, 3], 42)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["stats"]["passing_yards"], 223.5)
        self.assertEqual((records[0]["week"], records[0]["known_at"], records[0]["effective_at"]), (1, 42, 42))
        self.assertEqual(absent, [])

    def test_expected_bonus_counts_are_probabilities_not_mean_thresholds(self):
        stats, missing, _ = stat_line({"3": 299, "17": .25, "18": .03, "37": .1, "38": .01,
                                      "56": .2, "57": .02, "62": .15, "72": .25}, "QB")
        self.assertAlmostEqual(stats["passing_300_bonus_count"], .28)
        self.assertEqual(stats["passing_400_bonus_count"], .03)
        self.assertAlmostEqual(stats["rushing_100_bonus_count"], .11)
        self.assertAlmostEqual(stats["receiving_100_bonus_count"], .22)
        self.assertEqual(stats["fumbles_lost"], .25)
        self.assertEqual(stats["two_point_conversions"], .15)
        self.assertIn("passing_long_td_count", missing)

    def test_kicking_buckets_and_defense_bins_do_not_invent_scores(self):
        stats, _, _ = stat_line({"83": 3, "74": .5, "77": 1, "80": 1.5, "85": .2,
                                "86": 2, "88": .1}, "K")
        score = (5 * stats["field_goals_50_plus"] + 4 * stats["field_goals_40_49"]
                 + 3 * stats["field_goals_0_39"] - stats["missed_field_goals"]
                 + stats["extra_points"] - stats["missed_extra_points"])
        self.assertAlmostEqual(score, 12.7)
        defense, missing, _ = stat_line({"99": 2, "93": .01, "94": .1, "101": .02, "102": .03,
                                       "124": .1, "125": .05, "92": .2, "121": .3, "122": .2,
                                       "89": .006145698, "90": .027480763, "91": .115918857}, "DST")
        self.assertAlmostEqual(defense["defensive_tds"], .11)
        self.assertAlmostEqual(defense["return_tds"], .05)
        self.assertAlmostEqual(defense["points_allowed_35_plus"], .15)
        self.assertEqual(defense["points_allowed_0"], .006145698)
        self.assertNotIn("points_allowed_14_20", defense)
        self.assertIn("points_allowed_14_20", missing)
        self.assertIn("points_allowed_21_27", missing)

    def test_real_receiving_and_return_only_shapes_preserve_ppr(self):
        stats, _, _ = stat_line({"53": 3.210554873, "42": 31.3362663, "43": .148070945,
                                "62": .011810109, "63": .000262, "72": .033391202}, "WR")
        self.assertEqual(stats["receptions"], 3.210554873)
        ppr = (stats["receptions"] + stats["receiving_yards"] * .1 + stats["receiving_tds"] * 6
               + stats["two_point_conversions"] * 2 + stats["fumble_recovery_tds"] * 6 - stats["fumbles_lost"] * 2)
        self.assertAlmostEqual(ppr, 7.191016987)
        _, unavailable, _ = stat_line({"42": 31.3362663}, "WR")
        self.assertIn("receptions", unavailable)
        stats, _, _ = stat_line({"101": .023008714, "114": 50.70749062, "210": 1}, "RB")
        self.assertEqual(stats["return_tds"], .023008714)
        self.assertNotIn("rushing_yards", stats)

    def test_duplicates_and_malformed_forecasts_fail(self):
        row = {"seasonId": 2026, "statSourceId": 1, "statSplitTypeId": 1,
               "scoringPeriodId": 1, "stats": {"3": 200}}
        player = {"id": 7, "defaultPositionId": 1, "stats": [row, row]}
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            normalize([player], {7: "gsis"}, {"gsis": {"position": "QB"}}, 2026, [1], 42)
        for stats in [{"3": float("nan")}, {"3": True}, {"3": "200"}, {"210": 1}]:
            with self.assertRaises(ValueError):
                stat_line(stats, "QB")

    def test_no_season_or_weekly_evidence_reports_missing(self):
        records, missing = normalize([{"id": 7, "defaultPositionId": 1, "stats": []}],
                                     {7: "gsis"}, {"gsis": {"position": "QB"}}, 2026, [1], 42)
        self.assertEqual(records, [])
        self.assertEqual(missing, ["gsis"])


class IdentityAndCache(unittest.TestCase):
    def test_latest_roster_ids_and_defense_aliases_without_name_guessing(self):
        rows = [{"week": 1, "espn_id": "1", "gsis_id": "old"},
                {"week": 2, "espn_id": "2", "gsis_id": "current"},
                {"week": 2, "espn_id": "", "gsis_id": "unmapped"}]
        pool = {key: {} for key in ["old", "current", "unmapped"]}
        pool.update({"nfl-dst-was": {"position": "DST", "nfl_team": "WAS"},
                     "nfl-dst-la": {"position": "DST", "nfl_team": "LA"}})
        identities = crosswalk(rows, pool, [{"id": 28, "abbrev": "WSH"}, {"id": 14, "abbrev": "LAR"}])
        self.assertEqual(identities, {2: "current", -16028: "nfl-dst-was", -16014: "nfl-dst-la"})
        rows.append({"week": 2, "espn_id": "2", "gsis_id": "old"})
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            crosswalk(rows, {"current": {}, "old": {}}, [])

    def test_offline_replay_rejects_tampered_payload_and_changed_filter(self):
        import hashlib
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            raw = b'[{"id":7}]'
            (cache / "raw.json").write_bytes(raw)
            (cache / "test.manifest.json").write_text(json.dumps({"source_url": "url", "request_filter": {"week": 1},
                "file": "raw.json", "sha256": hashlib.sha256(raw).hexdigest()}))
            self.assertEqual(cached_json(cache, "test", "url", {"week": 1}, True)[0], [{"id": 7}])
            with self.assertRaisesRegex(ValueError, "request differs"):
                cached_json(cache, "test", "url", {"week": 2}, True)
            (cache / "raw.json").write_bytes(b'[]')
            with self.assertRaisesRegex(ValueError, "Hash mismatch"):
                cached_json(cache, "test", "url", {"week": 1}, True)


class DraftRanks(unittest.TestCase):
    @staticmethod
    def player(rank=44, format_name="PPR", **changes):
        row = {"rank": rank, "rankType": format_name, "rankSourceId": 0,
               "slotId": 0, "published": False, "auctionValue": 18}
        row.update(changes)
        return {"id": 3916387, "draftRanksByRankType": {format_name: row},
                "ownership": {"averageDraftPosition": 18.96},
                "rankings": {"0": [{"rank": 2, "rankType": "PPR", "slotId": 0}]}}

    def test_actual_lamar_shape_keeps_overall_rank_not_adp_or_positional_rank(self):
        rows = normalize_rankings([self.player()], {3916387: "lamar"}, 2026, 42)
        self.assertEqual(rows, [{"player_id": "lamar", "season": 2026,
                                "source": "ESPN draft rankings", "format": "ppr",
                                "rank": 44, "known_at": 42, "effective_at": 42}])
        self.assertNotIn("points", rows[0])
        self.assertNotIn("week", rows[0])

    def test_all_provider_formats_remain_distinct_without_half_ppr_invention(self):
        player = self.player()
        for format_name, rank in [("STANDARD", 58), ("SUPERFLEX", 5), ("ELIMINATION", 31)]:
            player["draftRanksByRankType"].update(self.player(rank, format_name)["draftRanksByRankType"])
        rows = normalize_rankings([player], {3916387: "lamar"}, 2026, 42)
        self.assertEqual({row["format"]: row["rank"] for row in rows},
                         {"ppr": 44, "standard": 58, "superflex": 5, "elimination": 31})
        self.assertNotIn("half-ppr", {row["format"] for row in rows})

    def test_absent_rank_does_not_fall_back_to_adp_or_expert_rank(self):
        player = self.player()
        del player["draftRanksByRankType"]
        self.assertEqual(normalize_rankings([player], {3916387: "lamar"}, 2026, 42), [])
        player["draftRanksByRankType"] = {"UNRECOGNIZED": {"rank": 1}}
        self.assertEqual(normalize_rankings([player], {3916387: "lamar"}, 2026, 42), [])

    def test_unpublished_flag_is_preserved_as_source_semantics_not_exclusion(self):
        player = self.player()
        self.assertFalse(player["draftRanksByRankType"]["PPR"]["published"])
        self.assertEqual(normalize_rankings([player], {3916387: "lamar"}, 2026, 42)[0]["rank"], 44)
        player["draftRanksByRankType"]["PPR"]["published"] = True
        self.assertEqual(normalize_rankings([player], {3916387: "lamar"}, 2026, 42)[0]["rank"], 44)

    def test_invalid_ranks_wrong_metadata_duplicates_and_unknown_ids_fail(self):
        for value in [0, -1, True, 1.5, "44", None, 10001]:
            with self.assertRaisesRegex(ValueError, "Invalid ESPN draft rank"):
                normalize_rankings([self.player(value)], {3916387: "lamar"}, 2026, 42)
        for changes in [{"rankType": "STANDARD"}, {"rankSourceId": 7}, {"slotId": 2}]:
            with self.assertRaisesRegex(ValueError, "metadata"):
                normalize_rankings([self.player(**changes)], {3916387: "lamar"}, 2026, 42)
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            normalize_rankings([self.player(), self.player()], {3916387: "lamar"}, 2026, 42)
        with self.assertRaisesRegex(ValueError, "unrequested"):
            normalize_rankings([self.player()], {}, 2026, 42)

    def test_provider_ties_preserve_ordinals(self):
        first, second = self.player(100), self.player(100)
        second["id"] = 2
        rows = normalize_rankings([first, second], {3916387: "first", 2: "second"}, 2026, 42)
        self.assertEqual([row["rank"] for row in rows], [100, 100])


if __name__ == "__main__":
    unittest.main()
