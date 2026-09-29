import type { Page } from '@playwright/test';
import { scoringPreset } from '../src/lib/scoring';
import { optimistic } from '../src/lib/league';
import type { LeagueState, CommandRequest } from '../src/lib/types';
import type { WaiverReport } from '../src/lib/analysis';
export function waiverReport(url: URL, revision = 0): WaiverReport {
  const week = Number(url.searchParams.get('week') ?? 1);
  const throughWeek = Number(url.searchParams.get('through_week') ?? 17);
  const optimism = Number(url.searchParams.get('optimism') ?? 0);
  const weekly = Array.from({ length: throughWeek - week + 1 }, (_, i) => ({
    week: week + i,
    conditional_gain: null,
    missing_forecast_players: [],
    gain: (i === 0 ? 2 : -0.5) + optimism,
    mean_gain: i === 0 ? 2 : -0.5,
    projected: 22,
    starts: i === 0,
  }));
  return {
    revision,
    position: url.searchParams.get('position'),
    recommendations: [],
    alternatives: [],
    total_candidates: 1,
    missing_forecast_players: [],
    team_id: url.searchParams.get('team') ?? 'brc',
    week,
    through_week: throughWeek,
    horizon: url.searchParams.get('horizon') === 'remaining' ? 'remaining' : 'week',
    optimism,
    warnings: [],
    candidates: [
      {
        projected: 22,
        recent_average: 19,
        recent_opportunities: 5,
        opportunity_change: 2,
        observations: [{ week: 1, points: 19, opportunities: 5 }],
        backup_gain: 3,
        backup_loss: 0,
        backup_loss_for: null,
        backup_for: 'allen',
        starts_in_weeks: [week],
        bye_cover_weeks: [],
        recommendation_reason: 'Improves the starting lineup this week',
        add: 'maye',
        drop: 'allen',
        this_week_gain: weekly[0].gain,
        later_weeks_gain: weekly.slice(1).reduce((sum, w) => sum + w.gain, 0),
        remaining_gain: weekly.reduce((sum, w) => sum + w.gain, 0),
        mean_this_week_gain: weekly[0].mean_gain,
        mean_later_weeks_gain: weekly.slice(1).reduce((sum, w) => sum + w.mean_gain, 0),
        mean_remaining_gain: weekly.reduce((sum, w) => sum + w.mean_gain, 0),
        known_later_weeks_gain: weekly.slice(1).reduce((sum, w) => sum + w.gain, 0),
        known_remaining_gain: weekly.reduce((sum, w) => sum + w.gain, 0),
        covered_weeks: weekly.length,
        total_weeks: weekly.length,
        weekly,
      },
    ],
  };
}
export const players = [
  {
    id: 'allen',
    name: 'Josh Allen',
    nfl_team: 'BUF',
    number: 17,
    position: 'QB',
    bye_week: 7,
    status: 'active',
  },
  {
    id: 'maye',
    name: 'Drake Maye',
    nfl_team: 'NE',
    number: 10,
    position: 'QB',
    bye_week: 14,
    status: 'active',
  },
  {
    id: 'walker',
    name: 'Kenneth Walker',
    nfl_team: 'SEA',
    number: 9,
    position: 'RB',
    bye_week: 8,
    status: 'active',
  },
  {
    id: 'chase',
    name: 'JaMarr Chase',
    nfl_team: 'CIN',
    number: 1,
    position: 'WR',
    bye_week: 10,
    status: 'active',
  },
];
export const fixture = (): LeagueState => ({
  revision: 0,
  config: {
    name: 'Sunday rivals · synthetic test',
    season: 2026,
    teams: [
      { id: 'brc', name: 'Brew Crew' },
      { id: 'fox', name: 'Foxes' },
      { id: 'owl', name: 'Night Owls' },
      { id: 'ram', name: 'Rams' },
    ],
    my_team: 'brc',
    starters: [
      { id: 'qb', positions: ['QB'] },
      { id: 'flex', positions: ['RB', 'WR', 'TE'] },
    ],
    bench_slots: 4,
    reserve_slots: 0,
    scoring: scoringPreset('ppr'),
    strategies: ['projected', 'vor'],
    projection_columns: null,
    upside_optimism: 0.5,
    show_upside: true,
    value_projection: 'average',
    vor_baseline: 'last_starter',
    vor_depth_overrides: {},
    vona_model: 'roster_marginal',
    espn_rank_format: 'ppr',
    analysis_columns: null,
    draft_order: ['brc', 'fox', 'owl', 'ram'],
    snake: true,
    roster_locked: true,
    draft_locked: true,
    position_limits: {},
    rival_team: null,
  },
  players: Object.fromEntries(players.map((p) => [p.id, p])),
  evidence: [],
  rankings: [],
  rosters: [],
  draft: [],
});
export async function mock(page: Page, initial = fixture(), options: { compact?: boolean } = {}) {
  let snapshot = initial;
  let offline = false;
  const commands: CommandRequest[] = [];
  const responseSnapshot = () =>
    options.compact ? { ...snapshot, evidence: [], rankings: [] } : snapshot;
  const strategies = [
    {
      id: 'projected',
      version: '1',
      label: 'Projected points',
      unit: 'points',
      higher_is_better: true,
    },
    {
      id: 'vor',
      version: '1',
      label: 'Value over replacement',
      unit: 'points',
      higher_is_better: true,
    },
  ];
  const meta = () => ({
    as_of: 1788652800,
    revision: snapshot.revision,
    season: 2026,
    week: 1,
    evidence_count: 8,
    latest_known_at: 1788652000,
    warnings: [],
  });
  await page.route('**/api/**', async (route) => {
    const url = new URL(route.request().url()),
      path = url.pathname;
    if (path === '/api/snapshot') return route.fulfill({ json: responseSnapshot() });
    if (path === '/api/strategies') return route.fulfill({ json: strategies });
    if (path === '/api/analysis/decisions')
      return route.fulfill({
        json: {
          season: 2026,
          week: Number(url.searchParams.get('week') ?? 1),
          as_of: 1788652800,
          team: url.searchParams.get('team'),
          revision: snapshot.revision,
          warnings: [],
          players: [],
        },
      });
    if (path === '/api/analysis/markets')
      return route.fulfill({
        json: {
          season: 2026,
          week: 1,
          fetched_at: 1788652800,
          provider_updated_at: null,
          stale: false,
          source_url: 'https://example.com/markets',
          warnings: [],
          games: [],
        },
      });
    if (path === '/api/events')
      return route.fulfill({
        json: commands.map((c, i) => ({ ...c, revision: i + 1, recorded_at: c.effective_at })),
      });
    if (path === '/api/commands') {
      if (offline) return route.abort();
      const c = route.request().postDataJSON() as CommandRequest;
      commands.push(c);
      snapshot = optimistic(snapshot, c);
      snapshot.revision++;
      return route.fulfill({ json: responseSnapshot() });
    }
    if (path === '/api/analysis/board')
      return route.fulfill({
        json: {
          team_id: 'brc',
          selected_projection_sources: snapshot.config.projection_columns,
          last_season: 2025,
          projection_sources: [],
          strategies,
          players: Object.values(snapshot.players).map((player, i) => ({
            player,
            owner: null,
            pick: null,
            projected_points: 30 - i * 4,
            upside_points: 30 - i * 4,
            recent_points: 20,
            last_season_points: i === 0 ? 305 : null,
            last_season_covered_weeks: i === 0 ? 17 : 0,
            source_projections: [],
            scores: strategies.map((s) => ({
              strategy: s.id,
              value: 30 - i * 4,
              explanation: 'Synthetic projection for UI test',
            })),
          })),
          meta: meta(),
        },
      });
    if (path === '/api/analysis/team') {
      const team = url.searchParams.get('team');
      return route.fulfill({
        json: {
          team_id: team,
          players: snapshot.rosters
            .filter((r) => r.team_id === team && !r.reserve)
            .map((r) => ({
              player: snapshot.players[r.player_id],
              team_id: team,
              source: r.source,
              acquired_at: r.acquired_at,
              draft_pick: r.draft_pick,
              reserve: false,
              projected_points: 25,
              actual_points: null,
              recent_points: 20,
              recent_minus_projection: -5,
              opportunity_change: null,
              weeks: [],
              signals: [],
              meta: meta(),
            })),
          lineups: [],
          projected_starting_points: 25,
          projected_roster_points: 30,
          actual_roster_points: null,
          position_points: { QB: 25 },
          signals: [],
          meta: meta(),
        },
      });
    }
    if (path === '/api/analysis/waivers')
      return route.fulfill({
        json: waiverReport(url, snapshot.revision),
      });
    if (path === '/api/analysis/trade')
      return route.fulfill({
        json: {
          transfers: route.request().postDataJSON().transfers,
          teams: [
            {
              strategy_gains: [{ strategy: 'projected', value: 2, explanation: 'Fixture' }],
              team_id: 'brc',
              before_points: 20,
              after_points: 22,
              projected_gain: 2,
              recent_points_change: -1,
              required_drops: [],
            },
            {
              strategy_gains: [{ strategy: 'projected', value: -2, explanation: 'Fixture' }],
              team_id: 'fox',
              before_points: 22,
              after_points: 20,
              projected_gain: -2,
              recent_points_change: 1,
              required_drops: [],
            },
          ],
          warnings: ['Trade acceptance is unknown.'],
        },
      });
    return route.fulfill({ json: [] });
  });
  return {
    commands,
    get snapshot() {
      return snapshot;
    },
    set offline(value: boolean) {
      offline = value;
    },
  };
}
