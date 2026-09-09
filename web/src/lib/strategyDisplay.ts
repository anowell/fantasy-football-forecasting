import type { Strategy } from './types';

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
  vor: 'VOR',
  roster_marginal: 'Lineup gain',
};
const descriptions: Record<string, string> = {
  projected:
    'Average forecast points from the selected projection sources, using league scoring. Season views prefer each source’s season total; otherwise they sum its supplied weeks. Only selected sources with available forecasts contribute; no selected sources means no forecast.',
  vor: 'Value over replacement: the selected-source average projected points above the best currently unowned alternative at the same position, excluding this player. Assumes that alternative can be acquired; use Lineup gain for flex positions and roster fit.',
  roster_marginal:
    'Gain in the best feasible starting lineup using selected projections and league scoring, including a required drop. Weekly-only forecasts optimize each week separately. Bench points do not count. With an empty starting slot, this can match Projected.',
};

export function strategyLabel(strategy: Strategy): string {
  return labels[strategy.id] ?? strategy.label;
}

export function strategyDescription(strategy: Strategy): string {
  return descriptions[strategy.id] ?? `${strategy.label} · ${strategy.unit}`;
}
