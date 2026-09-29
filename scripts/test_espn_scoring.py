import unittest

from espn_scoring import audit_scoring, translate_scoring


class ScoringAudit(unittest.TestCase):
    def audit(self, scoring, items):
        return audit_scoring({"scoring": scoring}, {"settings": {"scoringSettings": {"scoringItems": items}}})

    def test_matching_offense_with_position_overrides(self):
        result = self.audit({"receptions": 1}, [{"statId": 53, "points": 1}])
        self.assertTrue(result["matches"])
        result = self.audit({"receptions": 1}, [{"statId": 53, "points": 1, "pointsOverrides": {"4": 1.5}}])
        self.assertEqual(result["mismatches"], [{"field": "receptions", "local": 1, "espn": [1, 1.5]}])

    def test_split_kicker_bands_and_defense_rules_do_not_silently_match(self):
        result = self.audit({"field_goals_50_plus": 5, "points_allowed_35_plus": -4}, [
            {"statId": 198, "points": 5}, {"statId": 201, "points": 6},
            {"statId": 124, "points": 0, "pointsOverrides": {"16": -3}},
            {"statId": 125, "points": 0, "pointsOverrides": {"16": -5}},
            {"statId": 128, "points": 0, "pointsOverrides": {"16": 5}},
        ])
        fields = {item["field"]: item for item in result["mismatches"]}
        self.assertEqual(fields["field_goals_50_59"]["espn"], [5])
        self.assertEqual(fields["field_goals_60_plus"]["espn"], [6])
        self.assertEqual(fields["points_allowed_35_45"]["espn"], [-3])
        self.assertEqual(fields["points_allowed_46_plus"]["espn"], [-5])
        self.assertEqual(fields["yards_allowed_0_99"]["espn"], [5])
        self.assertEqual(result["unsupported_stat_ids"], [])
        self.assertFalse(result["matches"])

    def test_missing_scoring_item_means_zero_and_active_unknown_is_reported(self):
        result = self.audit({"missed_extra_points": -1}, [{"statId": 999, "points": 1}])
        self.assertEqual(result["mismatches"][0]["espn"], [0])
        self.assertEqual(result["unsupported_stat_ids"], [999])

    def test_exact_translation_handles_disjoint_bonus_bands_and_position_overrides(self):
        snapshot = {"settings": {"scoringSettings": {"scoringItems": [
            {"statId": 17, "points": 3}, {"statId": 18, "points": 5},
            {"statId": 198, "points": 5}, {"statId": 201, "points": 6},
            {"statId": 128, "points": 0, "pointsOverrides": {"16": 5}},
            {"statId": 206, "points": 2}, {"statId": 209, "points": 1},
        ]}}}
        scoring = translate_scoring(snapshot)
        self.assertEqual(scoring["passing_300_bonus_count"], 3)
        self.assertEqual(scoring["passing_400_bonus_count"], 2)
        self.assertEqual(scoring["field_goals_50_plus"], 0)
        self.assertEqual(scoring["field_goals_60_plus"], 6)
        self.assertEqual(scoring["yards_allowed_0_99"], 5)
        self.assertEqual(scoring["two_point_returns"], 2)
        self.assertEqual(scoring["one_point_safeties"], 1)
        self.assertTrue(audit_scoring({"scoring": scoring}, snapshot)["matches"])

    def test_translation_rejects_unsupported_and_nonuniform_rules(self):
        for items in [[{"statId": 999, "points": 1}],
                      [{"statId": 53, "points": 1, "pointsOverrides": {"4": 2}}],
                      [{"statId": 53, "points": 1, "isReverseItem": True}]]:
            with self.assertRaisesRegex(ValueError, "cannot be represented"):
                translate_scoring({"settings": {"scoringSettings": {"scoringItems": items}}})
