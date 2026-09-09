import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

test('Settings imports players, projections and rankings atomically through compact snapshots', async ({
  page,
}) => {
  const h = await mock(page, fixture(), { compact: true });
  const player = { ...players[0], id: 'new-ranked-player', name: 'New Ranked Player' };
  const evidence = {
    player_id: player.id,
    season: 2026,
    week: 1,
    kind: 'projection',
    source: 'Imported projection',
    known_at: 1788652800,
    effective_at: 1788652800,
    points: 24,
    stats: null,
    opportunity: null,
  };
  const ranking = {
    player_id: player.id,
    season: 2026,
    source: 'ESPN draft rankings',
    format: 'ppr',
    rank: 7,
    known_at: 1788652800,
    effective_at: 1788652800,
  };
  await page.goto('/settings');
  await page.getByLabel('Choose JSON file').setInputFiles({
    name: 'espn-import.json',
    mimeType: 'application/json',
    buffer: Buffer.from(
      JSON.stringify({ players: [player], evidence: [evidence], rankings: [ranking] }),
    ),
  });
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect.poll(() => h.commands.length).toBe(1);
  expect(h.commands[0].action).toEqual({
    action: 'batch',
    actions: [
      { action: 'import', players: [player], evidence: [evidence] },
      { action: 'import_rankings', rankings: [ranking] },
    ],
  });
  expect(h.snapshot.players[player.id]).toEqual(player);
  expect(h.snapshot.evidence).toEqual([evidence]);
  expect(h.snapshot.rankings).toEqual([ranking]);
  await expect
    .poll(() =>
      page.evaluate(() => {
        const saved = JSON.parse(localStorage.getItem('fff-tempo-v1')!);
        return {
          pending: saved.pending.length,
          evidence: saved.confirmed.evidence,
          rankings: saved.confirmed.rankings,
        };
      }),
    )
    .toEqual({ pending: 0, evidence: [], rankings: [] });
  await page.reload();
  const updated = { ...ranking, rank: 6, known_at: ranking.known_at + 10 };
  await page.getByLabel('Or paste JSON').fill(JSON.stringify({ rankings: [updated] }));
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect.poll(() => h.commands.length).toBe(2);
  expect(h.commands[1].action).toEqual({
    action: 'batch',
    actions: [
      { action: 'import', players: [], evidence: [] },
      { action: 'import_rankings', rankings: [updated] },
    ],
  });
  expect(h.snapshot.rankings).toEqual([ranking, updated]);
  await page.getByLabel('Or paste JSON').fill(JSON.stringify({ rankings: {} }));
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect(
    page.getByText('Players, evidence and rankings must be arrays when supplied.'),
  ).toBeVisible();
  expect(h.commands).toHaveLength(2);
});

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
            season_total_records: 0,
            estimated_stats: [],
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
  await status
    .getByText('Import or refresh projections from the terminal', { exact: true })
    .click();
  await expect(status.locator('code').first()).toHaveText('just import-espn 2026');
  await expect(status.getByText('just import-sleeper 2026', { exact: true })).toBeVisible();
  await expect(status.getByText('just import-fftoday 2026', { exact: true })).toBeVisible();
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

test('season forecasts identify omitted scoring inputs without inventing weekly coverage', async ({
  page,
}) => {
  const initial = fixture();
  initial.config.projection_columns = ['FFToday projections'];
  await mock(page, initial);
  await page.route('**/api/analysis/board?*', (route) =>
    route.fulfill({
      json: {
        team_id: 'brc',
        selected_projection_sources: ['FFToday projections'],
        last_season: 2025,
        reference_scoring: null,
        estimated_stats: ['fumbles_lost'],
        reference_estimated_stats: [],
        strategies: [
          {
            id: 'projected',
            label: 'Projected',
            unit: 'points',
            version: '1',
            higher_is_better: true,
          },
        ],
        projection_sources: [
          {
            source: 'FFToday projections',
            horizons: ['season_total'],
            scoring_basis: 'Raw stats rescored with league rules',
            players: 1,
            latest_known_at: 1788652000,
          },
        ],
        players: [
          {
            player: players[0],
            owner: null,
            pick: null,
            projected_points: 310,
            projected_covered_weeks: null,
            projected_estimated_stats: ['fumbles_lost'],
            last_season_points: 300,
            last_season_covered_weeks: 17,
            source_projections: [
              {
                source: 'FFToday projections',
                points: 310,
                horizon: 'season_total',
                covered_weeks: null,
                expected_weeks: null,
                estimated_stats: ['fumbles_lost'],
                latest_known_at: 1788652000,
              },
            ],
            scores: [{ strategy: 'projected', value: 310, explanation: 'Season forecast' }],
          },
        ],
        meta: {
          revision: 0,
          season: 2026,
          week: null,
          as_of: 1788652800,
          latest_known_at: 1788652000,
          evidence_count: 1,
          warnings: [],
          lineup_basis: 'season_total_proxy',
        },
      },
    }),
  );
  await page.goto('/draft');
  const metric = page.locator('.metric-primary').filter({ hasText: '310.0' });
  await expect(metric).toBeVisible();
  await expect(metric.locator('..')).toHaveAttribute(
    'title',
    /omitted contributions for fumbles lost/,
  );
  await expect(
    page.locator('th').getByRole('button', { name: 'FFToday projections', exact: true }),
  ).toHaveCount(0);
  await expect(metric.locator('..')).not.toHaveAttribute('title', /null\/null|0 weeks/);
  await page.getByText('Columns', { exact: true }).click();
  await expect(
    page.getByRole('checkbox', { name: 'FFToday projections', exact: true }),
  ).toBeChecked();
  await expect(
    page
      .getByRole('combobox', { name: 'Projection basis', exact: true })
      .locator('option[value="source:FFToday projections"]'),
  ).toHaveText('FFToday projections');
  await expect(page.getByText(/It does not model weekly substitutions/)).toBeVisible();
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
