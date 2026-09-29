import { expect, test } from '@playwright/test';
import { fixture, mock, waiverReport } from './fixture';

test('waiver priorities compare the same package now and later without changing the league', async ({
  page,
}) => {
  const h = await mock(page);
  const queries: URL[] = [];
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const url = new URL(route.request().url());
    queries.push(url);
    const report = waiverReport(url);
    const later = {
      ...report.candidates[0],
      add: 'walker',
      this_week_gain: -2,
      later_weeks_gain: 8,
      remaining_gain: 6,
      mean_this_week_gain: -2,
      mean_later_weeks_gain: 8,
      mean_remaining_gain: 6,
    };
    report.candidates =
      report.horizon === 'week' ? [...report.candidates, later] : [later, ...report.candidates];
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  const rows = page.locator('tbody > tr');
  await expect(rows.first()).toContainText('Drake Maye');
  await expect(rows.first().locator('td').nth(4)).toHaveText('+2.0');
  await expect(rows.first().locator('td').nth(5)).toHaveText('-8.0');
  await expect(rows.first().locator('td').nth(4).locator('.lime')).toBeVisible();
  await expect(rows.first().locator('td').nth(5).locator('.amber')).toBeVisible();
  await rows.first().getByRole('button', { name: 'Weekly impact' }).click();
  await expect(page.getByText('Helps now, costs later')).toBeVisible();
  await expect(page.getByLabel('Weekly lineup gains').locator('.week-cell')).toHaveCount(17);
  await page.getByLabel('Waiver priority').selectOption('remaining');
  await expect(rows.first()).toContainText('Kenneth Walker');
  await page.getByLabel('Season ends').selectOption('4');
  await expect(page.getByRole('columnheader', { name: 'Weeks 2–4', exact: true })).toBeVisible();
  await page.getByLabel('Waiver week').selectOption('18');
  await expect(page.getByLabel('Season ends')).toHaveValue('18');
  await expect.poll(() => queries.at(-1)?.searchParams.get('through_week')).toBe('18');
  expect(queries[0].searchParams.get('optimism')).toBe('0');
  expect(queries[0].searchParams.get('horizon')).toBe('week');
  expect(h.commands).toEqual([]);
  expect(h.snapshot.config.upside_optimism).toBe(0.5);
});

test('provider optimism keeps consensus visible and missing weeks unknown', async ({ page }) => {
  const h = await mock(page);
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const report = waiverReport(new URL(route.request().url()));
    const candidate = report.candidates[0];
    candidate.later_weeks_gain = null;
    candidate.mean_later_weeks_gain = null;
    candidate.remaining_gain = null;
    candidate.mean_remaining_gain = null;
    candidate.covered_weeks = 1;
    candidate.known_remaining_gain = candidate.this_week_gain!;
    candidate.known_later_weeks_gain = 0;
    candidate.weekly = candidate.weekly.map((w, i) =>
      i ? { ...w, gain: null, mean_gain: null } : w,
    );
    report.warnings = ['Weekly forecasts cover only 1 of 17 weeks.'];
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  await expect(page.getByRole('button', { name: 'Record acquisition' })).toBeEnabled();
  await page.getByLabel('Provider optimism').fill('0.5');
  const row = page.locator('tbody > tr').first();
  await expect(row.locator('td').nth(4)).toContainText('+2.5');
  await expect(row.locator('td').nth(4)).toContainText('+2.0 consensus');
  await expect(row.locator('td').nth(5)).toContainText('—');
  await expect(row.locator('td').nth(6)).toContainText('+2.5 covered subtotal');
  await expect(row.locator('td').nth(6)).toContainText('1/17 weeks covered');
  await page.getByText('Coverage and assumptions', { exact: true }).click();
  await expect(page.getByText('Weekly forecasts cover only 1 of 17 weeks.')).toBeVisible();
  await page.getByRole('button', { name: 'Weekly impact' }).click();
  await expect(page.getByLabel('Weekly lineup gains').locator('.week-cell').nth(1)).toContainText(
    '—',
  );
  expect(h.commands).toEqual([]);
  expect(h.snapshot.config.upside_optimism).toBe(0.5);
});

test('stale responses and failed refreshes cannot record an acquisition', async ({ page }) => {
  const h = await mock(page);
  let release: (() => void) | undefined;
  let delayed = false;
  const blocked = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const report = waiverReport(new URL(route.request().url()));
    if (report.horizon === 'remaining' && report.week === 1) {
      delayed = true;
      await blocked;
      report.candidates[0].add = 'chase';
    }
    if (report.week === 3)
      return route.fulfill({ status: 500, json: { error: 'Forecast refresh failed' } });
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  const record = page.getByRole('button', { name: 'Record acquisition' });
  await expect(record).toBeEnabled();
  await page.getByLabel('Waiver priority').selectOption('remaining');
  await expect(record).toHaveCount(0);
  await expect.poll(() => delayed).toBe(true);
  await expect(page.locator('tbody')).not.toContainText('Drake Maye');
  await page.getByLabel('Waiver week').selectOption('2');
  await expect(record).toBeEnabled();
  const staleResponse = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return (
      url.pathname === '/api/analysis/waivers' &&
      url.searchParams.get('week') === '1' &&
      url.searchParams.get('horizon') === 'remaining'
    );
  });
  release!();
  await staleResponse;
  await expect(page.locator('tbody')).toContainText('Drake Maye');
  await expect(page.locator('tbody')).not.toContainText('JaMarr Chase');
  await page.getByLabel('Waiver week').selectOption('3');
  await expect(page.getByRole('alert')).toBeVisible();
  await expect(record).toHaveCount(0);
  await expect(page.locator('tbody')).not.toContainText('Drake Maye');
  expect(h.commands).toEqual([]);
});

test('a report from another roster revision cannot be recorded', async ({ page }) => {
  await mock(page);
  await page.route('**/api/analysis/waivers?**', async (route) => {
    await route.fulfill({ json: waiverReport(new URL(route.request().url()), 99) });
  });
  await page.goto('/moves/waivers');
  await expect(page.locator('tbody')).toContainText('Drake Maye');
  await expect(page.getByRole('button', { name: 'Record acquisition' })).toBeDisabled();
});

test('kicker upgrades disclose the skill-player depth consumed by the drop', async ({ page }) => {
  const initial = fixture();
  initial.players.kicker = {
    id: 'kicker',
    name: 'Test Kicker',
    nfl_team: 'LAC',
    number: 11,
    position: 'K',
    bye_week: 5,
    status: 'active',
  };
  await mock(page, initial);
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const report = waiverReport(new URL(route.request().url()));
    report.candidates[0].add = 'kicker';
    report.candidates[0].drop = 'walker';
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  await expect(page.getByText('Uses skill-player depth')).toBeVisible();
  await page.getByRole('button', { name: 'Weekly impact' }).click();
  await expect(
    page.getByText(
      'Counts fixed-roster projected starts; future injuries and streaming are not modeled.',
    ),
  ).toBeVisible();
});

test('position filtering preserves candidate points and usage when starting lift is zero', async ({
  page,
}) => {
  const h = await mock(page);
  const queries: URL[] = [];
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const url = new URL(route.request().url());
    queries.push(url);
    const report = waiverReport(url);
    report.candidates[0].this_week_gain = 0;
    report.candidates[0].recommendation_reason = 'Bench this week; improves backup coverage';
    report.candidates[0].weekly[0] = { ...report.candidates[0].weekly[0], gain: 0, starts: false };
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  await page.getByLabel('Waiver position').selectOption('QB');
  await expect.poll(() => queries.at(-1)?.searchParams.get('position')).toBe('QB');
  const row = page.locator('tbody > tr').first();
  await expect(row).toContainText('QB · NE');
  await expect(row.locator('td').nth(1)).toContainText('22.0');
  await expect(row.getByLabel('Recent points and usage')).toContainText('19.0');
  await row.getByRole('button', { name: 'Weekly impact' }).click();
  const week = page.getByLabel('Weekly lineup gains').locator('.week-cell').first();
  await expect(week).toContainText('22.0 pts');
  await expect(week).toContainText('Bench');
  await expect(week).toContainText('0.0 lift');
  expect(h.commands).toEqual([]);
});

test('roster waiver lift shows actionable candidates with the required drop', async ({ page }) => {
  const h = await mock(page);
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const report = waiverReport(new URL(route.request().url()));
    report.recommendations = report.candidates;
    await route.fulfill({ json: report });
  });
  await page.goto('/rosters');
  const panel = page.getByRole('region', { name: 'Waiver lift', exact: true });
  await expect(panel).toContainText('Drake Maye');
  await expect(panel).toContainText('+2.0');
  await expect(panel).toContainText('Requires dropping Josh Allen');
  await expect(panel.getByRole('link', { name: 'Compare QB options' })).toHaveAttribute(
    'href',
    '/moves/waivers?team=brc&position=QB&week=1',
  );
  expect(h.commands).toEqual([]);
});

test('failed automatic week lookup requires an explicit week before acquisition', async ({
  page,
}) => {
  await mock(page);
  await page.route('**/api/analysis/decisions?**', (route) =>
    route.fulfill({ status: 503, json: { error: 'Unavailable' } }),
  );
  await page.goto('/moves/waivers');
  await expect(page.getByRole('alert')).toContainText('Choose a week explicitly');
  await expect(page.getByRole('button', { name: 'Record acquisition' })).toHaveCount(0);
  await page.getByLabel('Waiver week').selectOption('4');
  await expect(page.getByRole('button', { name: 'Record acquisition' })).toBeEnabled();
});

test('position selection clears stale results and updates without another interaction', async ({
  page,
}) => {
  await mock(page);
  let release!: () => void;
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  let requested = false;
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const url = new URL(route.request().url());
    const report = waiverReport(url);
    if (url.searchParams.get('position') === 'RB') {
      requested = true;
      await pending;
      report.candidates[0].add = 'walker';
    }
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers');
  await expect(page.locator('tbody')).toContainText('Drake Maye');
  await page.getByLabel('Waiver position').selectOption('RB');
  await expect.poll(() => requested).toBe(true);
  await expect(page.locator('tbody')).not.toContainText('Drake Maye');
  await expect(page.locator('tbody')).toContainText('Comparing available players');
  release();
  await expect(page.locator('tbody')).toContainText('Kenneth Walker');
});

test('one player row switches drop packages and explains conditional lift', async ({ page }) => {
  const h = await mock(page);
  await page.route('**/api/analysis/waivers?**', async (route) => {
    const report = waiverReport(new URL(route.request().url()));
    const candidate = report.candidates[0];
    candidate.add = 'walker';
    candidate.this_week_gain = null;
    candidate.weekly[0].gain = null;
    candidate.weekly[0].conditional_gain = 4;
    candidate.weekly[0].missing_forecast_players = ['chase'];
    report.alternatives = [{ ...candidate, drop: 'chase', this_week_gain: -3 }];
    await route.fulfill({ json: report });
  });
  await page.goto('/moves/waivers?position=RB');
  await expect(page.locator('tbody > tr')).toHaveCount(1);
  const row = page.locator('tbody > tr');
  await expect(row).toContainText('+4.0 if JaMarr Chase sits');
  await expect(row).toContainText('Exact lift unknown');
  await page.getByLabel('Drop option for Kenneth Walker').selectOption('chase');
  await expect(row.locator('td').nth(4)).toContainText('-3.0');
  await expect(row).not.toContainText('Exact lift unknown');
  await page.getByRole('button', { name: 'Record acquisition' }).click();
  await expect.poll(() => h.commands.length).toBe(1);
  expect(h.commands[0].action).toMatchObject({
    action: 'batch',
    actions: [
      { action: 'drop', player: 'chase' },
      { action: 'add', player: 'walker' },
    ],
  });
});
