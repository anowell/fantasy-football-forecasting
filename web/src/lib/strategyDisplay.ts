import type { EspnRankFormat, Strategy, ValueProjection } from './types';

export function valueProjectionLabel(basis: ValueProjection): string {
  return typeof basis === 'object'
    ? projectionSourceLabel(basis.source)
    : basis === 'upside'
      ? 'Upside'
      : 'Average of selected sources';
}

export const upsideDescription =
  'Selected-source average plus the optimism setting times the gap to the highest selected-source forecast. This is a scenario preference, not a probability or confidence level, and the highest forecast is not a true ceiling. One available source gives the same points as Projected; no selected sources means unavailable.';

export function projectionSourceLabel(source: string): string {
  switch (source) {
    case 'ESPN weekly projections':
      return 'ESPN';
    case 'Sleeper / RotoWire projections':
      return 'RotoWire';
    default:
      return source;
  }
}

const labels: Record<string, string> = {
  projected: 'Projected',
  upside: 'Upside',
  vor: 'VOR',
  vona: 'VONA',
  roster_marginal: 'Lineup gain',
};
const descriptions: Record<string, string> = {
  upside: upsideDescription,
  projected:
    'Average forecast points from the selected projection sources, using league scoring. Season views prefer each source’s season total; otherwise they sum its supplied weeks. Only selected sources with available forecasts contribute; no selected sources means no forecast.',
  vor: 'Value over replacement: points on the chosen VBD projection basis above the configured same-position baseline. Choose league starter scarcity, waiver depth, or a custom positional rank below. Baseline players and ranks appear in value tooltips.',
  vona: 'Value over next available: points on the chosen VBD projection basis above the same-position alternative remaining at your next turn under the selected opponent assumption. This is a draft scenario, not a probability or prediction of opponent behavior.',
  roster_marginal:
    'Gain in the best feasible starting lineup using the chosen VBD projection basis and league scoring, including a required drop. Seasonal Upside compares one starting lineup using source totals, including when those totals come from weekly forecasts. Other bases optimize each week separately when only weekly forecasts are available. Bench points do not count. With an empty starting slot, this can match the chosen forecast.',
};

export function strategyLabel(strategy: Strategy): string {
  return labels[strategy.id] ?? strategy.label;
}

export function strategyDescription(strategy: Strategy): string {
  return descriptions[strategy.id] ?? `${strategy.label} · ${strategy.unit}`;
}

export const espnRankFormatLabels: Record<EspnRankFormat, string> = {
  ppr: 'PPR',
  standard: 'Standard',
  superflex: 'Superflex',
  elimination: 'Elimination',
};
