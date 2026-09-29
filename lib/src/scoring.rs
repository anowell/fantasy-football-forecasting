use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct StatLine {
    #[serde(skip_serializing_if = "is_zero")]
    pub passing_yards: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub passing_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub interceptions: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub rushing_yards: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub rushing_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receptions: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receiving_yards: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receiving_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub two_point_conversions: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub fumbles_lost: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub fumble_recovery_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub return_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub extra_points: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub missed_extra_points: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub field_goals_0_39: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub field_goals_40_49: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub field_goals_50_plus: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub missed_field_goals: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub passing_300_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub passing_400_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub rushing_100_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub rushing_200_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receiving_100_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receiving_200_bonus_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub passing_long_td_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub rushing_long_td_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub receiving_long_td_count: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_sacks: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_interceptions: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_fumble_recoveries: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_tds: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_safeties: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub defensive_blocked_kicks: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_0: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_1_6: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_7_13: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_14_20: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_21_27: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_28_34: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_35_plus: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub field_goals_50_59: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub field_goals_60_plus: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_14_17: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_18_21: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_22_27: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_35_45: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub points_allowed_46_plus: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_0_99: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_100_199: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_200_299: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_300_349: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_350_399: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_400_449: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_450_499: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_500_549: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub yards_allowed_550_plus: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub two_point_returns: f64,
    #[serde(skip_serializing_if = "is_zero")]
    pub one_point_safeties: f64,
}

fn is_zero(value: &f64) -> bool {
    *value == 0.
}

impl StatLine {
    pub fn schema() -> serde_json::Value {
        let mut schema =
            serde_json::to_value(Scoring::default()).expect("Scoring serializes to JSON");
        for value in schema
            .as_object_mut()
            .expect("Scoring is an object")
            .values_mut()
        {
            *value = serde_json::json!(0.0);
        }
        schema
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Scoring {
    pub passing_yards: f64,
    pub passing_tds: f64,
    pub interceptions: f64,
    pub rushing_yards: f64,
    pub rushing_tds: f64,
    pub receptions: f64,
    pub receiving_yards: f64,
    pub receiving_tds: f64,
    pub two_point_conversions: f64,
    pub fumbles_lost: f64,
    pub fumble_recovery_tds: f64,
    pub return_tds: f64,
    pub extra_points: f64,
    pub missed_extra_points: f64,
    pub field_goals_0_39: f64,
    pub field_goals_40_49: f64,
    pub field_goals_50_plus: f64,
    pub missed_field_goals: f64,
    pub passing_300_bonus_count: f64,
    pub passing_400_bonus_count: f64,
    pub rushing_100_bonus_count: f64,
    pub rushing_200_bonus_count: f64,
    pub receiving_100_bonus_count: f64,
    pub receiving_200_bonus_count: f64,
    pub passing_long_td_count: f64,
    pub rushing_long_td_count: f64,
    pub receiving_long_td_count: f64,
    pub defensive_sacks: f64,
    pub defensive_interceptions: f64,
    pub defensive_fumble_recoveries: f64,
    pub defensive_tds: f64,
    pub defensive_safeties: f64,
    pub defensive_blocked_kicks: f64,
    pub points_allowed_0: f64,
    pub points_allowed_1_6: f64,
    pub points_allowed_7_13: f64,
    pub points_allowed_14_20: f64,
    pub points_allowed_21_27: f64,
    pub points_allowed_28_34: f64,
    pub points_allowed_35_plus: f64,
    pub field_goals_50_59: f64,
    pub field_goals_60_plus: f64,
    pub points_allowed_14_17: f64,
    pub points_allowed_18_21: f64,
    pub points_allowed_22_27: f64,
    pub points_allowed_35_45: f64,
    pub points_allowed_46_plus: f64,
    pub yards_allowed_0_99: f64,
    pub yards_allowed_100_199: f64,
    pub yards_allowed_200_299: f64,
    pub yards_allowed_300_349: f64,
    pub yards_allowed_350_399: f64,
    pub yards_allowed_400_449: f64,
    pub yards_allowed_450_499: f64,
    pub yards_allowed_500_549: f64,
    pub yards_allowed_550_plus: f64,
    pub two_point_returns: f64,
    pub one_point_safeties: f64,
}
impl Default for Scoring {
    fn default() -> Self {
        Self {
            passing_yards: 0.04,
            passing_tds: 4.,
            interceptions: -2.,
            rushing_yards: 0.1,
            rushing_tds: 6.,
            receptions: 1.,
            receiving_yards: 0.1,
            receiving_tds: 6.,
            two_point_conversions: 2.,
            fumbles_lost: -2.,
            fumble_recovery_tds: 6.,
            return_tds: 6.,
            extra_points: 1.,
            missed_extra_points: -1.,
            field_goals_0_39: 3.,
            field_goals_40_49: 4.,
            field_goals_50_plus: 5.,
            missed_field_goals: -1.,
            passing_300_bonus_count: 0.,
            passing_400_bonus_count: 0.,
            rushing_100_bonus_count: 0.,
            rushing_200_bonus_count: 0.,
            receiving_100_bonus_count: 0.,
            receiving_200_bonus_count: 0.,
            passing_long_td_count: 0.,
            rushing_long_td_count: 0.,
            receiving_long_td_count: 0.,
            defensive_sacks: 1.,
            defensive_interceptions: 2.,
            defensive_fumble_recoveries: 2.,
            defensive_tds: 6.,
            defensive_safeties: 2.,
            defensive_blocked_kicks: 2.,
            points_allowed_0: 10.,
            points_allowed_1_6: 7.,
            points_allowed_7_13: 4.,
            points_allowed_14_20: 1.,
            points_allowed_21_27: 0.,
            points_allowed_28_34: -1.,
            points_allowed_35_plus: -4.,
            field_goals_50_59: 0.,
            field_goals_60_plus: 0.,
            points_allowed_14_17: 0.,
            points_allowed_18_21: 0.,
            points_allowed_22_27: 0.,
            points_allowed_35_45: 0.,
            points_allowed_46_plus: 0.,
            yards_allowed_0_99: 0.,
            yards_allowed_100_199: 0.,
            yards_allowed_200_299: 0.,
            yards_allowed_300_349: 0.,
            yards_allowed_350_399: 0.,
            yards_allowed_400_449: 0.,
            yards_allowed_450_499: 0.,
            yards_allowed_500_549: 0.,
            yards_allowed_550_plus: 0.,
            two_point_returns: 0.,
            one_point_safeties: 0.,
        }
    }
}
impl Scoring {
    pub fn preset(id: &str) -> crate::Result<Self> {
        let receptions = match id {
            "non-ppr" => 0.0,
            "half-ppr" => 0.5,
            "ppr" => 1.0,
            _ => {
                return Err(crate::Error::Invalid(format!(
                    "Unknown scoring preset: {id}"
                )))
            }
        };
        Ok(Self {
            receptions,
            ..Self::default()
        })
    }

    pub fn fingerprint(&self) -> String {
        let bytes = serde_json::to_vec(self).expect("Scoring serializes to JSON");
        let hash = bytes.iter().fold(0xcbf29ce484222325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
        });
        format!("scoring-v1-{hash:016x}")
    }
    pub fn ppr() -> Self {
        Self::default()
    }
    pub fn half_ppr() -> Self {
        Self {
            receptions: 0.5,
            ..Self::default()
        }
    }
    pub fn no_ppr() -> Self {
        Self {
            receptions: 0.,
            ..Self::default()
        }
    }
    pub fn score(&self, s: &StatLine) -> f64 {
        macro_rules! sum { ($($field:ident),* $(,)?) => { 0.0 $(+ self.$field * s.$field)* }; }
        sum!(
            passing_yards,
            passing_tds,
            interceptions,
            rushing_yards,
            rushing_tds,
            receptions,
            receiving_yards,
            receiving_tds,
            two_point_conversions,
            fumbles_lost,
            fumble_recovery_tds,
            return_tds,
            extra_points,
            missed_extra_points,
            field_goals_0_39,
            field_goals_40_49,
            field_goals_50_plus,
            missed_field_goals,
            passing_300_bonus_count,
            passing_400_bonus_count,
            rushing_100_bonus_count,
            rushing_200_bonus_count,
            receiving_100_bonus_count,
            receiving_200_bonus_count,
            passing_long_td_count,
            rushing_long_td_count,
            receiving_long_td_count,
            defensive_sacks,
            defensive_interceptions,
            defensive_fumble_recoveries,
            defensive_tds,
            defensive_safeties,
            defensive_blocked_kicks,
            points_allowed_0,
            points_allowed_1_6,
            points_allowed_7_13,
            points_allowed_14_20,
            points_allowed_21_27,
            points_allowed_28_34,
            points_allowed_35_plus,
            field_goals_50_59,
            field_goals_60_plus,
            points_allowed_14_17,
            points_allowed_18_21,
            points_allowed_22_27,
            points_allowed_35_45,
            points_allowed_46_plus,
            yards_allowed_0_99,
            yards_allowed_100_199,
            yards_allowed_200_299,
            yards_allowed_300_349,
            yards_allowed_350_399,
            yards_allowed_400_449,
            yards_allowed_450_499,
            yards_allowed_500_549,
            yards_allowed_550_plus,
            two_point_returns,
            one_point_safeties,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_defense_probabilities_and_distance_bands_are_scored_without_rebinning() {
        let scoring = Scoring {
            defensive_sacks: 1.0,
            points_allowed_14_17: 1.0,
            points_allowed_35_45: -3.0,
            points_allowed_46_plus: -5.0,
            yards_allowed_100_199: 3.0,
            yards_allowed_400_449: -3.0,
            field_goals_50_plus: 0.0,
            field_goals_50_59: 5.0,
            field_goals_60_plus: 6.0,
            ..Scoring::default()
        };
        let defense = StatLine {
            defensive_sacks: 2.5,
            points_allowed_14_17: 0.2,
            points_allowed_35_45: 0.1,
            points_allowed_46_plus: 0.05,
            yards_allowed_100_199: 0.1,
            yards_allowed_400_449: 0.2,
            ..StatLine::default()
        };
        assert!((scoring.score(&defense) - 1.85).abs() < 1e-10);
        let kicker = StatLine {
            field_goals_50_plus: 2.0,
            field_goals_50_59: 1.0,
            field_goals_60_plus: 1.0,
            ..StatLine::default()
        };
        assert_eq!(scoring.score(&kicker), 11.0);
    }
}
