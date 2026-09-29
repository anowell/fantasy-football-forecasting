import { expect, test } from '@playwright/test';
import { fixture, mock } from './fixture';

const snapshot = (total: number, spread: number) => ({
  total,
  home_spread: spread,
  home_moneyline: -155,
  away_moneyline: 135,
  home_implied_points: (total - spread) / 2,
  away_implied_points: (total + spread) / 2,
});
const market = (home: string, away: string) => ({
  game_id: `${away}-${home}`,
  home,
  away,
  kickoff: '2026-09-13T17:00:00Z',
  status: 'STATUS_SCHEDULED',
  provider: 'Synthetic bookmaker',
  provider_updated_at: null,
  opening: snapshot(45.5, -2.5),
  latest: snapshot(47, -3),
  warnings: [],
});
const markets = () => ({
  season: 2026,
  week: 1,
  fetched_at: 1788998054,
  provider_updated_at: null,
  source_url: 'https://example.com/markets',
  stale: false,
  warnings: [],
  games: [market('HOU', 'BUF'), market('LAR', 'SF'), market('CAR', 'CHI')],
});

for (const width of [1280, 390]) {
  test(`team markets show roster games, source timing and game units at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 1000 });
    const initial = fixture();
    initial.players.walker = { ...initial.players.walker, nfl_team: 'LA' };
    initial.rosters = ['allen', 'walker'].map((player_id) => ({
      player_id,
      team_id: 'brc',
      slot: null,
      acquired_at: 1788652800,
      source: 'test',
      draft_pick: null,
      reserve: false,
    }));
    const h = await mock(page, initial);
    await page.route('**/api/analysis/markets?**', (route) => route.fulfill({ json: markets() }));
    await page.goto('/teams');
    const panel = page.locator('.market-context');
    await expect(
      panel.getByRole('heading', { name: 'No validated market adjustment' }),
    ).toBeVisible();
    await expect(panel.locator('table')).not.toBeVisible();
    await panel.getByText('Game market context · Week 1 · 2 roster games').click();
    await expect(panel.locator('tbody tr')).toHaveCount(2);
    await expect(panel).toContainText('BUF @ HOU');
    await expect(panel).toContainText('SF @ LAR');
    await expect(panel).not.toContainText('CHI @ CAR');
    await expect(panel.locator('tbody tr').first().locator('td').nth(1)).toHaveText('45.5 → 47');
    await expect(panel).toContainText('not fantasy points');
    await panel.getByLabel('Market details for BUF at HOU').click();
    await expect(panel).toContainText('Synthetic bookmaker');
    await expect(panel).toContainText('Provider update: unavailable');
    expect(h.commands).toEqual([]);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });
}

test('market failure preserves team analysis and retry can recover', async ({ page }) => {
  const initial = fixture();
  initial.rosters = [
    {
      player_id: 'allen',
      team_id: 'brc',
      slot: 'qb',
      acquired_at: 1,
      source: 'test',
      draft_pick: null,
      reserve: false,
    },
  ];
  await mock(page, initial);
  let failing = true;
  await page.route('**/api/analysis/markets?**', (route) =>
    failing
      ? route.fulfill({
          status: 503,
          json: { error: { code: 'upstream', message: 'Market source unavailable' } },
        })
      : route.fulfill({ json: markets() }),
  );
  await page.goto('/teams');
  const panel = page.locator('.market-context');
  await expect(panel.getByRole('status')).toContainText('Market data unavailable');
  await expect(page.getByRole('heading', { name: 'League comparison' })).toBeVisible();
  failing = false;
  await panel.getByRole('button', { name: 'Retry markets' }).click();
  await panel.getByText('Game market context · Week 1 · 1 roster games').click();
  await expect(panel.getByText('BUF @ HOU', { exact: true })).toBeVisible();
});
