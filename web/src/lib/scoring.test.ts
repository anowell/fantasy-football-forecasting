import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { SCORING_PRESETS, scoringLabel, scoringPreset, scoringPresetId } from './scoring';

describe('league scoring presets', () => {
  test('the complete baseline matches Rust defaults', () => {
    const rust = readFileSync(new URL('../../../lib/src/scoring.rs', import.meta.url), 'utf8');
    const defaults = rust.match(/impl Default for Scoring \{([\s\S]*?)\nimpl Scoring/)![1];
    const expected = Object.fromEntries(
      [...defaults.matchAll(/\b([a-z][a-z0-9_]*): (-?\d+(?:\.\d*)?),/g)].map((match) => [
        match[1],
        Number(match[2]),
      ]),
    );
    expect(scoringPreset('ppr')).toEqual(expected);
  });

  test('presets change receptions while retaining all other baseline weights', () => {
    const { receptions: _, ...baseline } = scoringPreset('ppr');
    for (const preset of SCORING_PRESETS) {
      const scoring = scoringPreset(preset.id);
      const { receptions, ...otherWeights } = scoring;
      expect(otherWeights).toEqual(baseline);
      expect(receptions).toBe(preset.receptions);
      expect(scoringLabel(scoring)).toBe(preset.label);
      expect(scoringPresetId(scoring)).toBe(preset.id);
    }
  });

  test('custom touchdown, kicking, defense and bonus rules cannot masquerade as PPR', () => {
    for (const key of [
      'passing_tds',
      'missed_field_goals',
      'points_allowed_0',
      'rushing_100_bonus_count',
    ]) {
      const custom = scoringPreset('ppr');
      custom[key] += 1;
      expect(scoringLabel(custom)).toBe('Custom scoring');
      expect(scoringPresetId(custom)).toBeNull();
    }
    expect(scoringLabel({ receptions: 1 })).toBe('Custom scoring');
    expect(scoringLabel({ ...scoringPreset('ppr'), unknown_bonus: 0 })).toBe('Custom scoring');
    expect(scoringLabel({ ...scoringPreset('ppr'), receptions: 0.75 })).toBe('Custom scoring');
  });

  test('reading custom rules preserves them, and choosing a preset creates an independent replacement', () => {
    const custom = { ...scoringPreset('half-ppr'), passing_tds: 6, rushing_100_bonus_count: 3 };
    const before = structuredClone(custom);
    scoringLabel(custom);
    scoringPresetId(custom);
    const replacement = scoringPreset('non-ppr');
    expect(custom).toEqual(before);
    expect(replacement.passing_tds).toBe(4);
    expect(replacement.rushing_100_bonus_count).toBe(0);
    replacement.passing_tds = 8;
    expect(scoringPreset('non-ppr').passing_tds).toBe(4);
  });
});
