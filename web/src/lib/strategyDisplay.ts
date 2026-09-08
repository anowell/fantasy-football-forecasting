import type { Strategy } from './types';

const labels: Record<string, string> = {
  projected: 'Projected',
  vor: 'VOR',
  roster_marginal: 'Lineup gain',
};
const descriptions: Record<string, string> = {
  projected:
    'Forecast points over the selected weeks, averaging available sources equally within each week.',
  vor: 'Value over replacement: points above the best currently unowned alternative at the same position, excluding this player. Assumes that alternative can be acquired; use Lineup gain for flex positions and roster fit.',
  roster_marginal:
    'Gain in the best feasible starting lineup, including a required drop. Bench points do not count. With an empty starting slot, this can match Projected.',
};

export function strategyLabel(strategy: Strategy): string {
  return labels[strategy.id] ?? strategy.label;
}

export function strategyDescription(strategy: Strategy): string {
  return descriptions[strategy.id] ?? `${strategy.label} · ${strategy.unit}`;
}
