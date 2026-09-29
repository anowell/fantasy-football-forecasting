import { expect, test } from '@playwright/test';
import { mock } from './fixture';

for (const started of [false, true]) {
  test(`waiver game context ${started ? 'withholds started lines' : 'shows team-side values and provenance'}`, async ({
    page,
  }) => {
    await mock(page);
    let requests = 0;
    await page.route('**/api/analysis/markets?**', (route) => {
      requests++;
      return route.fulfill({
        json: {
          season: 2026,
          week: 1,
          fetched_at: Math.floor(Date.now() / 1000),
          provider_updated_at: null,
          stale: false,
          source_url: 'https://example.com/markets',
          warnings: [],
          games: [
            {
              game_id: 'ne-buf',
              home: 'BUF',
              away: 'NE',
              kickoff: new Date(Date.now() + 86400000).toISOString(),
              status: started ? 'STATUS_IN_PROGRESS' : 'STATUS_SCHEDULED',
              provider: 'Test bookmaker',
              provider_updated_at: null,
              warnings: [],
              opening: {
                total: 49.5,
                home_spread: -3,
                home_implied_points: 26.25,
                away_implied_points: 23.25,
              },
              latest: {
                total: 48.5,
                home_spread: -7,
                home_implied_points: 27.75,
                away_implied_points: 20.75,
              },
            },
          ],
        },
      });
    });
    await page.goto('/moves/waivers');
    await page.getByRole('button', { name: 'Weekly impact', exact: true }).first().click();
    const market = page.getByLabel('NE Week 1 game market');
    if (started) {
      await expect(market).toHaveText('Game not open for pregame comparison');
      await expect(market).not.toContainText('48.5');
    } else {
      await expect(market).toContainText('Total 48.5');
      await expect(market).toContainText('NE +7');
      await expect(market).toContainText('NE implied 20.75');
      await expect(market).toContainText('(-2.5 since open)');
      await market.locator('summary').click();
      await expect(market).toContainText('Test bookmaker');
      await expect(market).toContainText('Provider update unknown');
      await expect(market).toContainText('not player fantasy points');
    }
    expect(requests).toBe(1);
  });
}
