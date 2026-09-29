import { expect, test } from '@playwright/test';
import { fixture, mock } from './fixture';

function decisions(week = 4, team = 'brc') {
  const player = (player_id: string, owner: string | null, projected: number | null) => ({
    bench_cover: player_id === 'walker' ? [{ unavailable_player_id: 'allen', gain: 3.5 }] : [],
    player_id,
    owner,
    projected,
    observations: [
      { week: 1, points: 0, opportunities: 0 },
      { week: 2, points: null, opportunities: null },
      { week: 3, points: 18, opportunities: 14 },
    ],
    games_observed: 2,
    recent_average: 9,
    opportunity_change: 14,
    forecasts: [
      {
        source: 'Current source',
        points: projected,
        change: 2,
        observed_at: 1790632800,
        withdrawn: false,
      },
      {
        source: 'Old source',
        points: null,
        change: null,
        observed_at: 1790546400,
        withdrawn: true,
      },
    ],
    forecast_change: 2,
    starter: player_id === 'allen',
    recorded_slot: player_id === 'walker' ? 'flex' : null,
    reserve: false,
    contribution_status: player_id === 'allen' ? 'Projected starter' : 'Bench cover',
    weekly_contributions: [
      {
        week,
        projected,
        starts: player_id === 'allen',
        contribution: player_id === 'allen' ? 2 : 0,
        bye_cover_for: [],
      },
    ],
    injury_replacement_gain: player_id === 'walker' ? 3.5 : null,
  });
  return {
    revision: 0,
    season: 2026,
    week,
    team,
    as_of: 1790632800,
    warnings: ['Most recent week may be incomplete.'],
    players: [
      player('allen', 'brc', 24),
      player('walker', 'brc', 16),
      player('maye', null, 22),
      player('chase', 'fox', null),
    ],
  };
}

for (const width of [1280, 390]) {
  test(`weekly decisions distinguish missing observations, ownership and coverage at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 1000 });
    const initial = fixture();
    const h = await mock(page, initial);
    await page.route('**/api/analysis/decisions?**', (route) => {
      const params = new URL(route.request().url()).searchParams;
      return route.fulfill({
        json: decisions(Number(params.get('week') ?? 4), params.get('team') ?? 'brc'),
      });
    });
    await page.goto('/teams');
    const panel = page.locator('.inseason-decisions');
    await expect(panel.getByRole('heading', { name: 'Roster decisions · Week 4' })).toBeVisible();
    await expect(page.getByLabel('Time window')).toHaveValue('auto');
    await expect(page.locator('.market-context')).toContainText('Week 4');
    const allen = panel
      .locator('tbody tr')
      .filter({ has: page.locator('.player-name', { hasText: 'Josh Allen' }) });
    await expect(allen.locator('.observations strong')).toHaveText(['0.0', '—', '18.0']);
    await expect(allen).toContainText('1 usable sources');
    await expect(allen).toContainText('+2.0 revision');
    const walker = panel.locator('tbody tr').filter({ hasText: 'Kenneth Walker' });
    await expect(walker).toContainText('+3.5 pts');
    await walker.getByLabel('Decision evidence for Kenneth Walker').click();
    await expect(walker).toContainText('No injury probability or future injury is assumed');
    await expect(walker).toContainText('If Josh Allen is unavailable: +3.5 starting points');
    await expect(walker).toContainText('Unavailable in latest source response');
    await expect(walker).toContainText('Saved starter · FLEX');
    await expect(allen).toContainText('Saved bench');
    await expect(allen).toContainText('Projected starter');
    await panel.getByRole('button', { name: 'Watchlist', exact: true }).click();
    await expect(panel.locator('tbody tr')).toHaveCount(2);
    await expect(panel).toContainText('Unclaimed in saved rosters');
    await expect(panel).toContainText('Foxes · trade only');
    await expect(panel).toContainText('confirm availability');
    await panel.getByLabel('Find player').fill('chase');
    await expect(panel.locator('tbody tr')).toHaveCount(1);
    await expect(panel.locator('tbody tr')).toContainText('— pts');
    expect(h.commands).toEqual([]);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
    await page.screenshot({ path: `/tmp/fff-inseason-${width}.png`, fullPage: true });
  });
}

test('manual week survives a delayed automatic response and team switch', async ({ page }) => {
  await mock(page);
  let release!: () => void;
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  let started!: () => void;
  const automaticStarted = new Promise<void>((resolve) => {
    started = resolve;
  });
  await page.route('**/api/analysis/decisions?**', async (route) => {
    const params = new URL(route.request().url()).searchParams;
    if (!params.has('week')) {
      started();
      await pending;
    }
    await route.fulfill({
      json: decisions(Number(params.get('week') ?? 4), params.get('team') ?? 'brc'),
    });
  });
  await page.goto('/teams');
  await automaticStarted;
  await page.getByLabel('Time window').selectOption('6');
  await expect(page.getByRole('heading', { name: 'Roster decisions · Week 6' })).toBeVisible();
  release();
  await page.getByRole('button', { name: 'Foxes', exact: true }).first().click();
  await expect(page.getByLabel('Time window')).toHaveValue('6');
  await expect(page.getByRole('heading', { name: 'Roster decisions · Week 6' })).toBeVisible();
  await expect(page.locator('.inseason-decisions tbody tr')).toHaveCount(1);
  await expect(page.locator('.inseason-decisions tbody tr')).toContainText('JaMarr Chase');
});

test('team decisions separate IR from bench and retain ownership', async ({ page }) => {
  const initial = fixture();
  initial.config.reserve_slots = 1;
  initial.rosters = [
    {
      player_id: 'walker',
      team_id: 'brc',
      reserve: true,
      slot: null,
      acquired_at: 1,
      source: 'test',
      draft_pick: null,
    },
  ];
  await mock(page, initial);
  await page.route('**/api/analysis/decisions?**', (route) => route.fulfill({ json: decisions() }));
  await page.goto('/teams');
  const panel = page.locator('.inseason-decisions');
  await expect(panel.locator('.player-name', { hasText: 'Kenneth Walker' })).toHaveCount(0);
  await panel.getByRole('button', { name: 'IR (1)', exact: true }).click();
  await expect(panel.locator('tbody tr')).toHaveCount(1);
  await expect(panel.locator('tbody tr')).toContainText('RB · IR');
  await panel.getByRole('button', { name: 'Watchlist', exact: true }).click();
  await expect(panel.locator('.player-name', { hasText: 'Kenneth Walker' })).toHaveCount(0);
});
