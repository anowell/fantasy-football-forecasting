import { expect, test } from '@playwright/test';
import { fixture, mock } from './fixture';

for (const width of [1280, 390]) {
  test(`IR stays outside active capacity and activates into a freed spot at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 1000 });
    const initial = fixture();
    initial.config.bench_slots = 0;
    initial.config.reserve_slots = 1;
    initial.rosters = [
      {
        player_id: 'allen',
        team_id: 'brc',
        slot: 'qb',
        reserve: false,
        acquired_at: 1,
        source: 'test',
        draft_pick: null,
      },
      {
        player_id: 'walker',
        team_id: 'brc',
        slot: null,
        reserve: true,
        acquired_at: 1,
        source: 'test',
        draft_pick: null,
      },
    ];
    const h = await mock(page, initial);
    await page.route('**/api/sync/espn', (route) =>
      route.fulfill({
        json: {
          status: 'synced',
          last_success: 1790640000,
          scoring_period_id: 3,
          changes: 1,
          warnings: ['ESPN defensive yardage bands are not supported.'],
        },
      }),
    );
    await page.goto('/rosters');
    await expect(page.getByRole('heading', { name: 'Injured reserve' })).toBeVisible();
    await expect(page.getByText('1 / 2 active', { exact: true })).toBeVisible();
    await expect(page.getByText('1 / 1 IR', { exact: true })).toBeVisible();
    await expect(page.getByLabel('Lineup slot for Kenneth Walker')).toHaveCount(0);
    await expect(page.getByRole('button', { name: 'Move to IR', exact: true })).toBeDisabled();
    await expect(page.getByRole('button', { name: 'Activate', exact: true })).toBeEnabled();
    const maye = page.locator('.roster-row').filter({ hasText: 'Drake Maye' });
    await maye.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(page.getByText('2 / 2 active', { exact: true })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Activate', exact: true })).toBeDisabled();
    await maye.getByRole('button', { name: 'Drop', exact: true }).click();
    await page.getByRole('button', { name: 'Activate', exact: true }).click();
    await expect(page.getByLabel('Lineup slot for Kenneth Walker')).toHaveValue('');
    await expect
      .poll(() => h.snapshot.rosters.find((r) => r.player_id === 'walker')?.reserve)
      .toBe(false);
    await expect(page.getByText('0 / 1 IR', { exact: true })).toBeVisible();
    const sync = page.getByRole('region', { name: 'ESPN roster sync' });
    await expect(sync).toContainText('ESPN Week 3 roster/lineup observation');
    await expect(sync).toContainText('projections use the selected planning week');
    await sync.getByRole('button', { name: 'Refresh ESPN rosters' }).click();
    await expect(sync).toContainText('ESPN defensive yardage bands are not supported.');
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });
}
