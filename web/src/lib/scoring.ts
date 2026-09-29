export type ScoringPresetId = 'ppr' | 'half-ppr' | 'non-ppr';

export const SCORING_PRESETS = [
  { id: 'ppr', label: 'PPR', receptions: 1 },
  { id: 'half-ppr', label: 'Half PPR', receptions: 0.5 },
  { id: 'non-ppr', label: 'Non-PPR', receptions: 0 },
] as const;

const BASELINE: Readonly<Record<string, number>> = Object.freeze({
  passing_yards: 0.04,
  passing_tds: 4,
  interceptions: -2,
  rushing_yards: 0.1,
  rushing_tds: 6,
  receptions: 1,
  receiving_yards: 0.1,
  receiving_tds: 6,
  two_point_conversions: 2,
  fumbles_lost: -2,
  fumble_recovery_tds: 6,
  return_tds: 6,
  extra_points: 1,
  missed_extra_points: -1,
  field_goals_0_39: 3,
  field_goals_40_49: 4,
  field_goals_50_plus: 5,
  missed_field_goals: -1,
  field_goals_50_59: 0,
  field_goals_60_plus: 0,
  points_allowed_14_17: 0,
  points_allowed_18_21: 0,
  points_allowed_22_27: 0,
  points_allowed_35_45: 0,
  points_allowed_46_plus: 0,
  yards_allowed_0_99: 0,
  yards_allowed_100_199: 0,
  yards_allowed_200_299: 0,
  yards_allowed_300_349: 0,
  yards_allowed_350_399: 0,
  yards_allowed_400_449: 0,
  yards_allowed_450_499: 0,
  yards_allowed_500_549: 0,
  yards_allowed_550_plus: 0,
  two_point_returns: 0,
  one_point_safeties: 0,

  passing_300_bonus_count: 0,
  passing_400_bonus_count: 0,
  rushing_100_bonus_count: 0,
  rushing_200_bonus_count: 0,
  receiving_100_bonus_count: 0,
  receiving_200_bonus_count: 0,
  passing_long_td_count: 0,
  rushing_long_td_count: 0,
  receiving_long_td_count: 0,
  defensive_sacks: 1,
  defensive_interceptions: 2,
  defensive_fumble_recoveries: 2,
  defensive_tds: 6,
  defensive_safeties: 2,
  defensive_blocked_kicks: 2,
  points_allowed_0: 10,
  points_allowed_1_6: 7,
  points_allowed_7_13: 4,
  points_allowed_14_20: 1,
  points_allowed_21_27: 0,
  points_allowed_28_34: -1,
  points_allowed_35_plus: -4,
});

export function scoringPreset(id: ScoringPresetId): Record<string, number> {
  const preset = SCORING_PRESETS.find((preset) => preset.id === id);
  if (!preset) throw new Error(`Unknown scoring preset: ${id}`);
  return { ...BASELINE, receptions: preset.receptions };
}

export function scoringPresetId(scoring: Record<string, number>): ScoringPresetId | null {
  if (
    Object.keys(scoring).length !== Object.keys(BASELINE).length ||
    Object.entries(BASELINE).some(([key, value]) => key !== 'receptions' && scoring[key] !== value)
  ) {
    return null;
  }
  return SCORING_PRESETS.find((preset) => preset.receptions === scoring.receptions)?.id ?? null;
}

export function scoringLabel(scoring: Record<string, number>): string {
  const id = scoringPresetId(scoring);
  return SCORING_PRESETS.find((preset) => preset.id === id)?.label ?? 'Custom scoring';
}
