import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

test('Settings shows imported source coverage and freshness without filling missing weeks', async ({
  page,
}) => {
  await mock(page);
  await page.route('**/api/data/sources?season=2026', (route) =>
    route.fulfill({
      json: {
        revision: 0,
        as_of: 1788652800,
        sources: [
          {
            source: 'ESPN weekly projections',
            scoring_basis: 'Raw stats scored with league rules',
            kind: 'projection',
            season: 2026,
            weeks: [1, 2, 4],
            players: 700,
            records: 2100,
            earliest_known_at: 1788650000,
            latest_known_at: 1788652000,
            latest_effective_at: 1788640000,
          },
        ],
      },
    }),
  );
  await page.goto('/settings');
  const status = page.getByRole('region', { name: 'Loaded data sources' });
  await expect(status.getByText('ESPN weekly projections', { exact: true })).toBeVisible();
  await expect(status.getByText('Weeks 1, 2, 4 · 700 players · 2,100 records')).toBeVisible();
  await expect(status.getByText(/Latest data available\/imported/)).toBeVisible();
  await status.getByText('Refresh ESPN projections from the terminal', { exact: true }).click();
  await expect(status.locator('code').first()).toHaveText('just import-espn 2026');
  await expect(status.locator('code').last()).toHaveText('just import-espn 2026 data/real.json');
  await page.setViewportSize({ width: 390, height: 844 });
  await status.scrollIntoViewIfNeeded();
  await page.evaluate(
    () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
  );
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
  await status.screenshot({ path: '/tmp/fff-sources-mobile.png' });
  await page.setViewportSize({ width: 1512, height: 982 });
  await status.scrollIntoViewIfNeeded();
  await page.evaluate(
    () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
  );
  await page.screenshot({ path: '/tmp/fff-sources-desktop.png' });
});

test('source status recovers from failure and refreshes after an imported revision', async ({
  page,
}) => {
  const h = await mock(page);
  let fail = true;
  let requests = 0;
  await page.route('**/api/data/sources?season=2026', (route) => {
    requests++;
    return fail
      ? route.fulfill({ status: 503, json: { error: { message: 'Source service unavailable' } } })
      : route.fulfill({ json: { revision: h.snapshot.revision, as_of: 1788652800, sources: [] } });
  });
  await page.goto('/settings');
  const status = page.getByRole('region', { name: 'Loaded data sources' });
  await expect(status.getByRole('alert')).toContainText('Could not load source status');
  fail = false;
  await status.getByRole('button', { name: 'Retry source status' }).click();
  await expect(status.getByText(/No data sources loaded for 2026/)).toBeVisible();
  const previousRequests = requests;
  await page
    .getByLabel('Or paste JSON')
    .fill(JSON.stringify({ players: [players[0]], evidence: [] }));
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect.poll(() => requests).toBeGreaterThan(previousRequests);
});

test('scoring presets save deliberately and advanced custom rules survive navigation', async ({
  page,
}) => {
  const initial = fixture();
  initial.config.scoring.passing_tds = 6;
  const h = await mock(page, initial);
  await page.goto('/settings');
  const preset = page.getByRole('combobox', { name: 'Scoring format', exact: true });
  await expect(preset).toHaveValue('custom');
  const passingTds = page.getByLabel('passing tds', { exact: true });
  await expect(passingTds).not.toBeVisible();
  await page.getByText(/^Advanced scoring · all/).click();
  await expect(passingTds).toHaveValue('6');
  expect(h.commands).toHaveLength(0);
  await preset.selectOption('half-ppr');
  await expect(passingTds).toHaveValue('4');
  await expect(page.getByLabel('receptions', { exact: true })).toHaveValue('0.5');
  expect(h.snapshot.config.scoring.passing_tds).toBe(6);
  await page.getByRole('button', { name: 'Save settings', exact: true }).click();
  await expect.poll(() => h.snapshot.config.scoring.receptions).toBe(0.5);
  await expect.poll(() => h.snapshot.config.scoring.passing_tds).toBe(4);
  await page.reload();
  await expect(preset).toHaveValue('half-ppr');
  await expect(passingTds).not.toBeVisible();
  await page.getByText(/^Advanced scoring · all/).click();
  await passingTds.fill('6');
  await expect(preset).toHaveValue('custom');
  await page.getByRole('button', { name: 'Save settings', exact: true }).click();
  await expect.poll(() => h.snapshot.config.scoring.passing_tds).toBe(6);
  await page.reload();
  await expect(preset).toHaveValue('custom');
  await page.getByText(/^Advanced scoring · all/).click();
  await expect(passingTds).toHaveValue('6');
});
